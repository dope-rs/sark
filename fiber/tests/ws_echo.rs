pub mod common;
pub mod ws;

use std::{
    io::{Read as _, Write as _},
    net::{Shutdown, TcpStream},
};

use dope_test::alloc::Tracker;
use ws::{
    bytes::Payload as _,
    echo::Echo,
    peer::{OPENING, Peer as _},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn split_writes_echo() {
    Echo::run(1, None, None, |bind| {
        for split in [1, 15, OPENING.len() - 3] {
            let mut sock = TcpStream::try_socket(bind).expect("WebSocket test peer");
            sock.write_all(&OPENING[..split])
                .expect("opening prefix write");
            sock.write_all(&OPENING[split..])
                .expect("opening tail write");
            let (head, _) = sock.try_head(&mut Vec::new()).expect("WebSocket test peer");
            assert!(head.starts_with(b"HTTP/1.1 101"), "split {split}");
        }

        let mut sock = TcpStream::try_socket(bind).expect("WebSocket test peer");
        let mut input = OPENING.to_vec();
        input.extend(b"coalesced".masked(0x1, true));
        sock.write_all(&input).expect("coalesced opening write");
        let (head, mut tail) = sock.try_head(&mut Vec::new()).expect("WebSocket test peer");
        assert!(head.starts_with(b"HTTP/1.1 101"));
        assert_eq!(
            sock.try_next(&mut tail).expect("WebSocket test peer"),
            (0x1, b"coalesced".to_vec())
        );
    });
}

#[test]
fn echo_roundtrips() {
    Echo::run(6, None, None, |bind| {
        let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");

        let big = vec![0xCD; 1000];
        let frames = [
            (0x1, b"alpha".as_slice()),
            (0x2, b"bravo!!"),
            (0x1, b""),
            (0x2, big.as_slice()),
        ];
        let mut batch = Vec::new();
        for &(code, data) in &frames {
            batch.extend(data.masked(code, true));
        }
        sock.write_all(&batch).expect("echo batch write");
        for (code, data) in frames {
            assert_eq!(
                sock.try_next(&mut buf).expect("WebSocket test peer"),
                (code, data.to_vec())
            );
        }

        sock.write_all(&b"foo".masked(0x1, false))
            .expect("fragment prefix write");
        sock.write_all(&b"bar".masked(0x0, true))
            .expect("fragment tail write");
        assert_eq!(
            sock.try_next(&mut buf).expect("WebSocket test peer"),
            (0x1, b"foobar".to_vec())
        );

        let frame = b"charlie".masked(0x1, true);
        sock.write_all(&frame[..3]).expect("frame prefix write");
        sock.write_all(&frame[3..]).expect("frame tail write");
        assert_eq!(
            sock.try_next(&mut buf).expect("WebSocket test peer"),
            (0x1, b"charlie".to_vec())
        );

        sock.write_all(&b"hb".masked(0x9, true))
            .expect("ping write");
        assert_eq!(
            sock.try_next(&mut buf).expect("WebSocket test peer"),
            (0xA, b"hb".to_vec())
        );
    });
}

#[test]
fn controls_survive_load() {
    Echo::run(512, None, None, |bind| {
        let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
        let data = [0x5a; 256];
        let mut batch = Vec::new();
        for _ in 0..256 {
            batch.extend(data.masked(0x2, true));
        }
        batch.extend(b"causal-ping".masked(0x9, true));
        sock.write_all(&batch[..1]).expect("batch prefix write");
        sock.write_all(&batch[1..]).expect("batch tail write");

        for _ in 0..256 {
            assert_eq!(
                sock.try_next(&mut buf).expect("echo before pong"),
                (0x2, data.to_vec())
            );
        }
        assert_eq!(
            sock.try_next(&mut buf).expect("causal pong"),
            (0xa, b"causal-ping".to_vec())
        );

        let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
        let mut batch = Vec::new();
        for _ in 0..256 {
            batch.extend(data.masked(0x2, true));
        }
        let close = [0x03, 0xe8, b'b', b'y', b'e'];
        batch.extend(close.masked(0x8, true));
        sock.write_all(&batch[..1])
            .expect("close batch prefix write");
        sock.write_all(&batch[1..]).expect("close batch tail write");

        for _ in 0..256 {
            assert_eq!(
                sock.try_next(&mut buf).expect("echo before close"),
                (0x2, data.to_vec())
            );
        }
        assert_eq!(
            sock.try_next(&mut buf).expect("causal close"),
            (0x8, close.to_vec())
        );
    });
}

#[test]
fn rejects_invalid_opening() {
    Echo::run(0, None, None, |bind| {
        let mut socket = TcpStream::try_socket(bind).expect("WebSocket peer");
        socket
            .write_all(b"GET / HTTP/1.1\r\nHost: x\r\nX-Nul: safe\0shadow\r\n\r\n")
            .expect("invalid opening");
        let (head, _) = socket.try_head(&mut Vec::new()).expect("rejection");
        assert!(head.starts_with(b"HTTP/1.1 400"));
        assert_eq!(socket.read(&mut [0]).expect("rejection EOF"), 0);
    });
}

#[test]
fn rejects_invalid_close() {
    Echo::run(0, None, None, |bind| {
        let (mut socket, mut buffered) = TcpStream::try_connect(bind).expect("WebSocket peer");
        socket
            .write_all(&1005u16.to_be_bytes().masked(0x8, true))
            .expect("invalid close");
        let (opcode, payload) = socket.try_next(&mut buffered).expect("protocol close");
        assert_eq!((opcode, payload.close_code()), (0x8, Some(1002)));
        assert_eq!(socket.read(&mut [0]).expect("close EOF"), 0);
    });
}

#[test]
fn invalid_utf8_closes_1007() {
    Echo::run(0, None, None, |bind| {
        let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
        let mut data = 1000u16.to_be_bytes().to_vec();
        data.extend_from_slice(&[0xff, 0xfe]);
        sock.write_all(&data.masked(0x8, true))
            .expect("invalid close write");
        let (op, p) = sock.try_next(&mut buf).expect("WebSocket test peer");
        assert_eq!(op, 0x8);
        assert_eq!(p.close_code(), Some(1007));
    });
}

#[test]
fn close_echoes_reason() {
    Echo::run(0, None, None, |bind| {
        let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
        let mut data = 1000u16.to_be_bytes().to_vec();
        data.extend_from_slice(b"bye");
        sock.write_all(&data.masked(0x8, true))
            .expect("close reason write");
        let (op, p) = sock.try_next(&mut buf).expect("WebSocket test peer");
        assert_eq!(op, 0x8);
        assert_eq!(p, data);
    });
}

#[test]
fn rejects_frame_headers() {
    let extended = |length: u64, mask: [u8; 4]| {
        let mut wire = [0; 14];
        wire[..2].copy_from_slice(&[0x82, 0xff]);
        wire[2..10].copy_from_slice(&length.to_be_bytes());
        wire[10..].copy_from_slice(&mask);
        wire
    };
    let oversize = extended(16 * 1024 * 1024 + 1, [0; 4]);
    let reserved = extended(1 << 63, [0; 4]);
    let overlong = extended(65535, [1, 2, 3, 4]);
    Echo::run(0, None, None, |bind| {
        for (wire, code) in [
            (oversize.as_slice(), 1009),
            (reserved.as_slice(), 1002),
            (overlong.as_slice(), 1002),
            (&[0x82, 0xfe, 0, 1, 1, 2, 3, 4], 1002),
            (&[0x81, 3, b'a', b'b', b'c'], 1002),
            (&[0x89, 0xfe, 0, 0x7e, 1, 2, 3, 4], 1002),
        ] {
            let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
            sock.write_all(wire).expect("invalid frame");
            let (opcode, payload) = sock.try_next(&mut buf).expect("protocol close");
            assert_eq!(
                (opcode, payload.close_code()),
                (0x8, Some(code)),
                "{wire:?}"
            );
        }
    });
}

#[test]
fn message_cap_closes_1009() {
    Echo::run(1, None, Some(8), |bind| {
        let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
        let first = b"abcd".masked(0x2, false);
        sock.write_all(&first).expect("fragment write");
        sock.write_all(&b"efgh".masked(0x0, true))
            .expect("continuation write");
        assert_eq!(
            sock.try_next(&mut buf).expect("message at limit"),
            (0x2, b"abcdefgh".to_vec())
        );

        sock.write_all(&first).expect("fragment write");
        sock.write_all(&[0x80, 0x85, 1, 2, 3, 4])
            .expect("continuation head write");

        let (op, data) = sock.try_next(&mut buf).expect("WebSocket test peer");
        assert_eq!(op, 0x8);
        assert_eq!(data.close_code(), Some(1009));
    });
}

#[test]
fn control_at_zero_limit() {
    Echo::run(1, None, Some(0), |bind| {
        let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
        sock.write_all(&b"".masked(0x2, true))
            .expect("empty message write");
        assert_eq!(
            sock.try_next(&mut buf).expect("empty message echo"),
            (0x2, Vec::new())
        );
        sock.write_all(&b"ping".masked(0x9, true))
            .expect("ping write");
        assert_eq!(
            sock.try_next(&mut buf).expect("pong at zero message cap"),
            (0xa, b"ping".to_vec())
        );

        sock.write_all(&[0x82, 0x81, 1, 2, 3, 4])
            .expect("nonempty message head write");
        let (op, data) = sock.try_next(&mut buf).expect("message exceeds zero cap");
        assert_eq!(op, 0x8);
        assert_eq!(data.close_code(), Some(1009));
    });
}

#[test]
fn valid_before_bad_closes() {
    Echo::run(1, None, None, |bind| {
        let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
        let mut batch = b"A".masked(0x1, true);
        batch.extend_from_slice(&[0x81, 0x03]);
        sock.write_all(&batch).expect("mixed batch write");

        assert_eq!(
            sock.try_next(&mut buf).expect("WebSocket test peer"),
            (0x1, b"A".to_vec())
        );
        let (opcode, data) = sock.try_next(&mut buf).expect("WebSocket test peer");
        assert_eq!(opcode, 0x8);
        assert_eq!(data.close_code(), Some(1002));
    });
}

#[test]
fn preserves_queued_bytes() {
    Echo::run(17, None, None, |bind| {
        let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket peer");
        let mut batch = Vec::new();
        for id in 0..16u8 {
            batch.extend([id; 4096].masked(0x2, true));
        }
        let large: Vec<_> = (0..65536).map(|index| (index % 251) as u8).collect();
        batch.extend(large[..32768].masked(0x2, false));
        batch.extend(b"between".masked(0x9, true));
        batch.extend(large[32768..].masked(0x0, true));
        batch.extend([3, 232].masked(0x8, true));
        sock.write_all(&batch).expect("pipeline write");
        assert_eq!(sock.peek(&mut [0]).expect("queued responses"), 1);
        for id in 0..16u8 {
            assert_eq!(
                sock.try_next(&mut buf).expect("ordered 4KiB echo"),
                (0x2, vec![id; 4096])
            );
        }
        assert_eq!(
            sock.try_next(&mut buf).expect("fragment pong"),
            (0xa, b"between".to_vec())
        );
        assert_eq!(
            sock.try_next(&mut buf).expect("owned assembled echo"),
            (0x2, large)
        );
        assert_eq!(
            sock.try_next(&mut buf).expect("ordered close"),
            (0x8, vec![3, 232])
        );
    });
}

#[test]
fn amplifies_once() {
    let reply = vec![0xa7; 64 * 1024];
    Echo::run(65, Some(&reply), None, |bind| {
        let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket peer");
        let mut batch = Vec::new();
        for id in 0..64u8 {
            batch.extend([id].masked(0x2, true));
        }
        sock.write_all(&batch).expect("amplified pipeline");
        assert_eq!(sock.peek(&mut [0]).expect("queued responses"), 1);
        sock.write_all(&[64].masked(0x2, true))
            .expect("arrival after queued output");
        sock.shutdown(Shutdown::Write)
            .expect("peer EOF preserves responses");
        for _ in 0..65 {
            assert_eq!(
                sock.try_next(&mut buf).expect("large reply"),
                (0x2, reply.clone())
            );
        }
        let mut end = [0; 1];
        assert_eq!(
            sock.read(&mut end)
                .expect("server EOF after every response"),
            0
        );
    });
}
