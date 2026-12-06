use dope_test::alloc::Tracker;
use sark_ws::server::Session;
pub mod common;

use o3::buffer::{resident, segments, storage, write};
use sark_core::duplex::machine;
use std::{
    cell::Cell,
    io::{Read as _, Write as _},
    net::{Shutdown, TcpStream},
};

use crate::common::{
    echo::{Echo, OPENING},
    peer::Peer as _,
    protocol::Payload as _,
};

#[test]
fn keeps_admitted_prefix() {
    use common::app::Limited;
    use sark_core::duplex::{Directive, Session as _};
    use sark_ws::server::Error;
    use write::Sink as _;

    for room in [0, 160] {
        let mut session = Session::new(Limited(Cell::new(None)), 32, 32);
        let wire = b"x".try_masked(1, true).expect("frame");
        let input = segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
            storage::Shared::try_copy(&wire).expect("owner"),
        ))
        .expect("nonempty frame");
        let mut bytes = [0; 161];
        let mut writer = write::raw::Slice::new(&mut bytes[..1 + room]);
        writer.write_byte(b'!').expect("previous output");
        let mut pending = None;
        let end = session.receive(input, writer.reborrow(), &mut Vec::new(), &mut pending);
        assert!(matches!(end, Directive::FinishSession));
        assert!(matches!(
            session.handler().0.take(),
            Some(Error::Capacity(error))
                if matches!(error.into_parts(), (need, 0) if need.get() == 3)
        ));
        assert_eq!(pending.is_some(), room == 0);
        let mut output = writer.into_mut().to_vec();
        if let Some(owner) = pending {
            for chunk in &owner {
                output.extend_from_slice(chunk);
            }
        }
        assert_eq!(output, b"!\x81\x02ok");
    }
}

#[test]
fn rejects_short_opening() {
    use sark_ws::server::Response;
    use write::Sink as _;

    let mut bytes = [0xa5; 129];
    let mut writer = write::raw::Slice::new(&mut bytes);
    writer.write_byte(b'!').expect("previous output");
    let error = Response::upgrade_into(writer.reborrow(), &[b'x'; 28]).expect_err("one byte short");
    let (required, room) = error.into_parts();
    assert_eq!((required.get(), room), (129, 128));
    assert_eq!(writer.into_mut(), b"!");
    assert_eq!(bytes[1..], [0xa5; 128]);
}

#[test]
fn retains_tail_and_output() {
    assert_eq!(
        size_of::<sark_ws::server::ConnState>(),
        size_of::<sark_ws::server::ConnState<()>>()
            + size_of::<Option<dope::manifold::network::conn::egress::NonEmpty<storage::Shared>>>()
    );
    for eof in [false, true] {
        let calls = Cell::new(0);
        let echo = Echo {
            calls: &calls,
            repeat: None,
            activity: &|_| {},
            failed: &|error| panic!("session failure: {error:?}"),
        };
        let mut session = machine::Machine::new(Session::new(echo, 1024, 1024));
        let mut scratch = Vec::new();
        if eof {
            let mut bytes = [];
            let mut writer = write::raw::Slice::new(&mut bytes);
            let Ok(Some(mut emit)) = session.prepare(writer.stage(), &mut scratch) else {
                panic!("initial activation");
            };
            assert!(emit.output().is_none(), "initial output");
            emit.commit();
        }
        let mut first = [b'x'; 256].try_masked(0x2, true).expect("first frame");
        let mut tail = if eof {
            [b'y'; 256].try_masked(0x2, true)
        } else {
            b"end".try_masked(0x1, true)
        }
        .expect("tail frame");
        if !eof {
            tail.extend(1000u16.to_be_bytes().try_masked(0x8, true).expect("close"));
        }
        first.push(tail[0]);
        let mut input = segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
            storage::Shared::try_copy(&first).expect("first owner"),
        ));
        segments::raw::Data::try_extend(
            &mut input,
            segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
                storage::Shared::try_copy(&tail[1..]).expect("tail owner"),
            ))
            .expect("nonempty tail frame"),
        )
        .expect("segmented input");
        let machine::Access::Vacant(slot) = session.input() else {
            panic!("initial input slot");
        };
        slot.commit(input.expect("nonempty input"));
        let mut output = Vec::new();
        let mut deferred = false;
        let mut owned = 0;
        for _ in 0..8 {
            let mut prefix = [0; 160];
            let mut writer = write::raw::Slice::new(&mut prefix);
            let Ok(Some(mut emit)) = session.prepare(writer.stage(), &mut scratch) else {
                panic!("output admission");
            };
            let body = if !deferred && emit.output().is_some() {
                assert_eq!(calls.get(), 1);
                deferred = true;
                assert!(matches!(
                    emit.pending::<(), ()>(()),
                    machine::Transaction::Pending { .. }
                ));
                if eof {
                    session.finish(()).expect("input EOF").0.commit();
                }
                None
            } else {
                let body = emit.output().take();
                if body.is_some() {
                    assert_eq!(calls.get(), owned + 1);
                }
                emit.commit();
                body
            };
            output.extend_from_slice(writer.into_mut());
            if let Some(body) = body {
                owned += 1;
                for chunk in &body {
                    output.extend_from_slice(chunk);
                }
                if eof && owned == 2 {
                    assert!(matches!(session.progress(), machine::Progress::Finished));
                }
            }
            if matches!(session.progress(), machine::Progress::Finished) {
                break;
            }
        }
        let mut expected = b"\x82\x7e\x01\x00".to_vec();
        expected.extend_from_slice(&[b'x'; 256]);
        if eof {
            expected.extend_from_slice(b"\x82\x7e\x01\x00");
            expected.extend_from_slice(&[b'y'; 256]);
        } else {
            expected.extend_from_slice(b"\x81\x03end\x88\x02\x03\xe8");
        }
        assert_eq!(output, expected);
        assert_eq!(calls.get(), 2);
        assert!(deferred);
        assert!(matches!(session.progress(), machine::Progress::Finished));
    }
}

#[test]
fn defers_final_fragment() {
    let calls = Cell::new(0);
    let echo = Echo {
        calls: &calls,
        repeat: None,
        activity: &|_| {},
        failed: &|error| panic!("session failure: {error:?}"),
    };
    let mut session = machine::Machine::new(Session::new(echo, 1024, 1024));
    let mut wire = b"x".try_masked(0x2, true).expect("first message");
    wire.extend([b'a'; 16].try_masked(0x2, false).expect("fragment"));
    wire.extend([b'b'; 48].try_masked(0x0, true).expect("final fragment"));
    let machine::Access::Vacant(slot) = session.input() else {
        panic!("initial input slot");
    };
    slot.commit(
        segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
            storage::Shared::try_copy(&wire).expect("input"),
        ))
        .expect("nonempty input"),
    );
    let mut scratch = Vec::new();
    let mut output = Vec::new();
    for pass in 0..2 {
        let mut prefix = [0; 160];
        let mut writer = write::raw::Slice::new(&mut prefix);
        let Ok(Some(mut emit)) = session.prepare(writer.stage(), &mut scratch) else {
            panic!("output admission");
        };
        let body = emit.output().take();
        emit.commit();
        output.extend_from_slice(writer.into_mut());
        if let Some(body) = body {
            for chunk in &body {
                output.extend_from_slice(chunk);
            }
        }
        assert_eq!(calls.get(), pass + 1);
    }
    let mut expected = b"\x82\x01x\x82\x40".to_vec();
    expected.extend([b'a'; 16]);
    expected.extend([b'b'; 48]);
    assert_eq!(output, expected);
}

#[test]
fn split_writes_echo() {
    Echo::run(
        1,
        None,
        None,
        |bind| {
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
            input.extend(
                b"coalesced"
                    .try_masked(0x1, true)
                    .expect("WebSocket test peer"),
            );
            sock.write_all(&input).expect("coalesced opening write");
            let (head, mut tail) = sock.try_head(&mut Vec::new()).expect("WebSocket test peer");
            assert!(head.starts_with(b"HTTP/1.1 101"));
            assert_eq!(
                sock.try_next(&mut tail).expect("WebSocket test peer"),
                (0x1, b"coalesced".to_vec())
            );
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}"),
        |result| result.expect("echo server"),
    )
    .expect("echo runtime");
}

#[test]
fn echo_roundtrips() {
    Echo::run(
        6,
        None,
        None,
        |bind| {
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
                batch.extend(data.try_masked(code, true).expect("batch frame"));
            }
            sock.write_all(&batch).expect("echo batch write");
            for (code, data) in frames {
                assert_eq!(
                    sock.try_next(&mut buf).expect("WebSocket test peer"),
                    (code, data.to_vec())
                );
            }

            sock.write_all(&b"foo".try_masked(0x1, false).expect("WebSocket test peer"))
                .expect("fragment prefix write");
            sock.write_all(&b"bar".try_masked(0x0, true).expect("WebSocket test peer"))
                .expect("fragment tail write");
            assert_eq!(
                sock.try_next(&mut buf).expect("WebSocket test peer"),
                (0x1, b"foobar".to_vec())
            );

            let frame = b"charlie"
                .try_masked(0x1, true)
                .expect("WebSocket test peer");
            sock.write_all(&frame[..3]).expect("frame prefix write");
            sock.write_all(&frame[3..]).expect("frame tail write");
            assert_eq!(
                sock.try_next(&mut buf).expect("WebSocket test peer"),
                (0x1, b"charlie".to_vec())
            );

            sock.write_all(&b"hb".try_masked(0x9, true).expect("WebSocket test peer"))
                .expect("ping write");
            assert_eq!(
                sock.try_next(&mut buf).expect("WebSocket test peer"),
                (0xA, b"hb".to_vec())
            );
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}"),
        |result| result.expect("echo server"),
    )
    .expect("echo runtime");
}

#[test]
fn controls_survive_load() {
    Echo::run(
        512,
        None,
        None,
        |bind| {
            let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
            let data = [0x5a; 256];
            let mut batch = Vec::new();
            for _ in 0..256 {
                batch.extend(data.try_masked(0x2, true).expect("WebSocket test peer"));
            }
            batch.extend(
                b"causal-ping"
                    .try_masked(0x9, true)
                    .expect("WebSocket test peer"),
            );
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
                batch.extend(data.try_masked(0x2, true).expect("WebSocket test peer"));
            }
            let close = [0x03, 0xe8, b'b', b'y', b'e'];
            batch.extend(close.try_masked(0x8, true).expect("WebSocket test peer"));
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
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}"),
        |result| result.expect("echo server"),
    )
    .expect("echo runtime");
}

#[test]
fn rejects_invalid_opening() {
    Echo::run(
        0,
        None,
        None,
        |bind| {
            let mut socket = TcpStream::try_socket(bind).expect("WebSocket peer");
            socket
                .write_all(b"GET / HTTP/1.1\r\nHost: x\r\nX-Nul: safe\0shadow\r\n\r\n")
                .expect("invalid opening");
            let (head, _) = socket.try_head(&mut Vec::new()).expect("rejection");
            assert!(head.starts_with(b"HTTP/1.1 400"));
            let version = b"\r\nSec-WebSocket-Version: 13\r\n";
            assert!(head.windows(version.len()).any(|field| field == version));
            assert_eq!(socket.read(&mut [0]).expect("rejection EOF"), 0);
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}"),
        |result| result.expect("echo server"),
    )
    .expect("echo runtime");
}

#[test]
fn rejects_invalid_close() {
    Echo::run(
        0,
        None,
        None,
        |bind| {
            let (mut socket, mut buffered) = TcpStream::try_connect(bind).expect("WebSocket peer");
            socket
                .write_all(
                    &1005u16
                        .to_be_bytes()
                        .try_masked(0x8, true)
                        .expect("close frame"),
                )
                .expect("invalid close");
            let (opcode, payload) = socket.try_next(&mut buffered).expect("protocol close");
            assert_eq!((opcode, payload.close_code()), (0x8, Some(1002)));
            assert_eq!(socket.read(&mut [0]).expect("close EOF"), 0);
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}"),
        |result| result.expect("echo server"),
    )
    .expect("echo runtime");
}

#[test]
fn invalid_utf8_closes_1007() {
    Echo::run(
        0,
        None,
        None,
        |bind| {
            let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
            let mut data = 1000u16.to_be_bytes().to_vec();
            data.extend_from_slice(&[0xff, 0xfe]);
            sock.write_all(&data.try_masked(0x8, true).expect("WebSocket test peer"))
                .expect("invalid close write");
            let (op, p) = sock.try_next(&mut buf).expect("WebSocket test peer");
            assert_eq!(op, 0x8);
            assert_eq!(p.close_code(), Some(1007));
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}"),
        |result| result.expect("echo server"),
    )
    .expect("echo runtime");
}

#[test]
fn close_echoes_reason() {
    Echo::run(
        0,
        None,
        None,
        |bind| {
            let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
            let mut data = 1000u16.to_be_bytes().to_vec();
            data.extend_from_slice(b"bye");
            sock.write_all(&data.try_masked(0x8, true).expect("WebSocket test peer"))
                .expect("close reason write");
            let (op, p) = sock.try_next(&mut buf).expect("WebSocket test peer");
            assert_eq!(op, 0x8);
            assert_eq!(p, data);
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}"),
        |result| result.expect("echo server"),
    )
    .expect("echo runtime");
}

#[test]
fn large_frame_closes_1009() {
    Echo::run(
        0,
        None,
        None,
        |bind| {
            let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
            let mut frame = vec![0x82u8, 0x80 | 127];
            frame.extend_from_slice(&((16 * 1024 * 1024u64) + 1).to_be_bytes());
            frame.extend_from_slice(&[0, 0, 0, 0]);
            sock.write_all(&frame).expect("large frame write");
            let (op, p) = sock.try_next(&mut buf).expect("WebSocket test peer");
            assert_eq!(op, 0x8);
            assert_eq!(p.close_code(), Some(1009));
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}"),
        |result| result.expect("echo server"),
    )
    .expect("echo runtime");
}

#[test]
fn bad_length_closes_1002() {
    Echo::run(
        0,
        None,
        None,
        |bind| {
            let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
            let mut frame = vec![0x82u8, 0x80 | 127];
            frame.extend_from_slice(&0x8000_0000_0000_0000u64.to_be_bytes());
            frame.extend_from_slice(&[0, 0, 0, 0]);
            sock.write_all(&frame).expect("invalid length write");
            let (op, p) = sock.try_next(&mut buf).expect("WebSocket test peer");
            assert_eq!(op, 0x8);
            assert_eq!(p.close_code(), Some(1002));
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}"),
        |result| result.expect("echo server"),
    )
    .expect("echo runtime");
}

#[test]
fn unmasked_closes_1002() {
    Echo::run(
        0,
        None,
        None,
        |bind| {
            let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
            sock.write_all(&[0x81u8, 0x03, b'a', b'b', b'c'])
                .expect("unmasked frame write");
            let (op, p) = sock.try_next(&mut buf).expect("WebSocket test peer");
            assert_eq!(op, 0x8);
            assert_eq!(p.close_code(), Some(1002));
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}"),
        |result| result.expect("echo server"),
    )
    .expect("echo runtime");
}

/// Rejects an oversized masked PING using its header before its payload arrives.
#[test]
fn large_ping_closes_1002() {
    Echo::run(
        0,
        None,
        None,
        |bind| {
            let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
            sock.write_all(&[0x89, 0xfe, 0x00, 0x7e, 1, 2, 3, 4])
                .expect("large ping write");
            let (op, data) = sock.try_next(&mut buf).expect("WebSocket test peer");
            assert_eq!(op, 0x8);
            assert_eq!(data.close_code(), Some(1002));
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}"),
        |result| result.expect("echo server"),
    )
    .expect("echo runtime");
}

/// Accepts the aggregate limit and rejects excess at the continuation header.
#[test]
fn message_cap_closes_1009() {
    Echo::run(
        1,
        None,
        Some(8),
        |bind| {
            let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
            let first = b"abcd".try_masked(0x2, false).expect("WebSocket test peer");
            sock.write_all(&first).expect("fragment write");
            sock.write_all(&b"efgh".try_masked(0x0, true).expect("WebSocket test peer"))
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
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}"),
        |result| result.expect("echo server"),
    )
    .expect("echo runtime");
}

#[test]
fn control_at_zero_limit() {
    Echo::run(
        1,
        None,
        Some(0),
        |bind| {
            let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
            sock.write_all(&b"".try_masked(0x2, true).expect("WebSocket test peer"))
                .expect("empty message write");
            assert_eq!(
                sock.try_next(&mut buf).expect("empty message echo"),
                (0x2, Vec::new())
            );
            sock.write_all(&b"ping".try_masked(0x9, true).expect("WebSocket test peer"))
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
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}"),
        |result| result.expect("echo server"),
    )
    .expect("echo runtime");
}

#[test]
fn noncanonical_closes_1002() {
    Echo::run(
        0,
        None,
        None,
        |bind| {
            for header in [vec![0x82, 0xfe, 0x00, 0x01, 1, 2, 3, 4], {
                let mut frame = vec![0x82, 0xff];
                frame.extend_from_slice(&65535u64.to_be_bytes());
                frame.extend_from_slice(&[1, 2, 3, 4]);
                frame
            }] {
                let (mut sock, mut buf) =
                    TcpStream::try_connect(bind).expect("WebSocket test peer");
                sock.write_all(&header).expect("noncanonical head write");
                let (op, data) = sock.try_next(&mut buf).expect("WebSocket test peer");
                assert_eq!(op, 0x8);
                assert_eq!(data.close_code(), Some(1002));
            }
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}"),
        |result| result.expect("echo server"),
    )
    .expect("echo runtime");
}

#[test]
fn valid_before_bad_closes() {
    Echo::run(
        1,
        None,
        None,
        |bind| {
            let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket test peer");
            let mut batch = b"A".try_masked(0x1, true).expect("WebSocket test peer");
            batch.extend_from_slice(&[0x81, 0x03]);
            sock.write_all(&batch).expect("mixed batch write");

            assert_eq!(
                sock.try_next(&mut buf).expect("WebSocket test peer"),
                (0x1, b"A".to_vec())
            );
            let (opcode, data) = sock.try_next(&mut buf).expect("WebSocket test peer");
            assert_eq!(opcode, 0x8);
            assert_eq!(data.close_code(), Some(1002));
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}"),
        |result| result.expect("echo server"),
    )
    .expect("echo runtime");
}

#[test]
fn preserves_queued_bytes() {
    Echo::run(
        17,
        None,
        None,
        |bind| {
            let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket peer");
            let mut batch = Vec::new();
            for id in 0..16u8 {
                batch.extend([id; 4096].try_masked(0x2, true).expect("4KiB frame"));
            }
            let large: Vec<_> = (0..65536).map(|index| (index % 251) as u8).collect();
            batch.extend(
                large[..32768]
                    .try_masked(0x2, false)
                    .expect("fragment prefix"),
            );
            batch.extend(b"between".try_masked(0x9, true).expect("fragment control"));
            batch.extend(large[32768..].try_masked(0x0, true).expect("fragment tail"));
            batch.extend([3, 232].try_masked(0x8, true).expect("close after data"));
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
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}"),
        |result| result.expect("echo server"),
    )
    .expect("echo runtime");
}

#[test]
fn amplifies_once() {
    let reply = vec![0xa7; 64 * 1024];
    Echo::run(
        65,
        Some(&reply),
        None,
        |bind| {
            let (mut sock, mut buf) = TcpStream::try_connect(bind).expect("WebSocket peer");
            let mut batch = Vec::new();
            for id in 0..64u8 {
                batch.extend([id].try_masked(0x2, true).expect("small request"));
            }
            sock.write_all(&batch).expect("amplified pipeline");
            assert_eq!(sock.peek(&mut [0]).expect("queued responses"), 1);
            sock.write_all(&[64].try_masked(0x2, true).expect("later request"))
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
        },
        |native| assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}"),
        |result| result.expect("echo server"),
    )
    .expect("echo runtime");
}

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();
