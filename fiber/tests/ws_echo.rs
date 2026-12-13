pub mod common;

use std::{
    io::{ErrorKind, Read as _, Write as _},
    net::Shutdown,
    thread,
    time::{Duration, Instant},
};

use common::h1::ws::{
    FRAME, Failure, Plan,
    bytes::{Opening as _, Payload as _},
    echo::{Echo, Scenario},
    peer::{ACCEPTED, BAD_KEY, OPENING, Peer},
};
use dope_test::alloc::Tracker;
use sark_ws::{inbound, server};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

const REPLY: usize = 4 * 1024 * 1024;
const WAIT: Duration = Duration::from_secs(5);

#[test]
fn split_writes_echo() -> Result<(), Failure> {
    Echo::try_run(1, None, None, |bind| {
        for split in [1, 15, OPENING.len() - 3] {
            let mut peer = Peer::try_new(bind)?;
            peer.try_send(&OPENING[..split])?;
            peer.try_send(&OPENING[split..])?;
            peer.try_bytes(ACCEPTED)?;
        }

        let mut peer = Peer::try_new(bind)?;
        let mut input = OPENING.to_vec();
        input.extend(b"coalesced".try_masked(0x1, true)?);
        peer.try_send(&input)?;
        peer.try_bytes(ACCEPTED)?;
        peer.try_frame(0x1, b"coalesced")
    })
}

#[test]
fn echo_roundtrips() -> Result<(), Failure> {
    Echo::try_run(6, None, None, |bind| {
        let mut peer = Peer::try_connect(bind)?;
        let frames = [
            (0x1, b"alpha".as_slice()),
            (0x2, b"bravo!!"),
            (0x1, b""),
            (0x2, &[0xCD; 1000]),
        ];
        let mut batch = Vec::new();
        for (code, data) in frames {
            batch.extend(data.try_masked(code, true)?);
        }
        peer.try_send(&batch)?;
        for (code, data) in frames {
            peer.try_frame(code, data)?;
        }

        peer.try_send(&b"foo".try_masked(0x1, false)?)?;
        peer.try_send(&b"bar".try_masked(0x0, true)?)?;
        peer.try_frame(0x1, b"foobar")?;

        let frame = b"charlie".try_masked(0x1, true)?;
        peer.try_send(&frame[..3])?;
        peer.try_send(&frame[3..])?;
        peer.try_frame(0x1, b"charlie")?;
        peer.try_send(&b"hb".try_masked(0x9, true)?)?;
        peer.try_frame(0xa, b"hb")
    })
}

#[test]
fn controls_survive_load() -> Result<(), Failure> {
    Echo::try_run(512, None, None, |bind| {
        let data = [0x5a; 256];
        let mut batch = data.try_masked(0x2, true)?.repeat(256);
        let len = batch.len();
        for (code, reply, body) in [
            (0x9, 0xa, b"causal-ping".as_slice()),
            (0x8, 0x8, b"\x03\xe8bye"),
        ] {
            let mut peer = Peer::try_connect(bind)?;
            batch.truncate(len);
            batch.extend(body.try_masked(code, true)?);
            peer.try_send(&batch[..1])?;
            peer.try_send(&batch[1..])?;
            for _ in 0..256 {
                peer.try_frame(0x2, &data)?;
            }
            peer.try_frame(reply, body)?;
        }
        Ok(())
    })
}

#[test]
fn rejects_invalid_opening() -> Result<(), Failure> {
    Echo::try_run(0, None, None, |bind| {
        let mut peer = Peer::try_new(bind)?;
        peer.try_send(b"GET / HTTP/1.1\r\nHost: x\r\nX-Nul: safe\0shadow\r\n\r\n")?;
        peer.try_status(b"HTTP/1.1 400")?;
        peer.try_eof()
    })
}

#[test]
fn close_replies() -> Result<(), Failure> {
    Echo::try_run(0, None, None, |bind| {
        for (data, reply) in [
            (
                1005u16.to_be_bytes().as_slice(),
                1002u16.to_be_bytes().as_slice(),
            ),
            (b"\x03\xe8\xff\xfe", &1007u16.to_be_bytes()),
            (b"\x03\xe8bye", b"\x03\xe8bye"),
        ] {
            let mut peer = Peer::try_connect(bind)?;
            peer.try_send(&data.try_masked(0x8, true)?)?;
            peer.try_frame(0x8, reply)?;
            peer.try_eof()?;
        }
        Ok(())
    })
}

#[test]
fn rejects_frame_headers() -> Result<(), Failure> {
    let [oversize, reserved, overlong] = [
        (FRAME as u64 + 1, [0; 4]),
        (1 << 63, [0; 4]),
        (65535, [1, 2, 3, 4]),
    ]
    .map(|(length, mask)| {
        let mut wire = [0; 14];
        wire[..2].copy_from_slice(&[0x82, 0xff]);
        wire[2..10].copy_from_slice(&length.to_be_bytes());
        wire[10..].copy_from_slice(&mask);
        wire
    });
    Echo::try_run(0, None, None, |bind| {
        for (wire, code) in [
            (oversize.as_slice(), 1009),
            (reserved.as_slice(), 1002),
            (overlong.as_slice(), 1002),
            (&[0x82, 0xfe, 0, 1, 1, 2, 3, 4], 1002),
            (&[0x81, 3, b'a', b'b', b'c'], 1002),
            (&[0x89, 0xfe, 0, 0x7e, 1, 2, 3, 4], 1002),
        ] {
            let mut peer = Peer::try_connect(bind)?;
            peer.try_send(wire)?;
            peer.try_close(code)?;
        }
        Ok(())
    })
}

#[test]
fn message_cap_closes_1009() -> Result<(), Failure> {
    Echo::try_run(1, None, Some(8), |bind| {
        let mut peer = Peer::try_connect(bind)?;
        let first = b"abcd".try_masked(0x2, false)?;
        peer.try_send(&first)?;
        peer.try_send(&b"efgh".try_masked(0x0, true)?)?;
        peer.try_frame(0x2, b"abcdefgh")?;

        peer.try_send(&first)?;
        peer.try_send(&[0x80, 0x85, 1, 2, 3, 4])?;
        peer.try_close(1009)
    })
}

#[test]
fn control_at_zero_limit() -> Result<(), Failure> {
    Echo::try_run(1, None, Some(0), |bind| {
        let mut peer = Peer::try_connect(bind)?;
        peer.try_send(&b"".try_masked(0x2, true)?)?;
        peer.try_frame(0x2, b"")?;
        peer.try_send(&b"ping".try_masked(0x9, true)?)?;
        peer.try_frame(0xa, b"ping")?;
        peer.try_send(&[0x82, 0x81, 1, 2, 3, 4])?;
        peer.try_close(1009)
    })
}

#[test]
fn valid_before_bad_closes() -> Result<(), Failure> {
    Echo::try_run(1, None, None, |bind| {
        let mut peer = Peer::try_connect(bind)?;
        let mut batch = b"A".try_masked(0x1, true)?;
        batch.extend_from_slice(&[0x81, 0x03]);
        peer.try_send(&batch)?;
        peer.try_frame(0x1, b"A")?;
        peer.try_close(1002)
    })
}

#[test]
fn preserves_queued_bytes() -> Result<(), Failure> {
    Echo::try_run(17, None, None, |bind| {
        let mut peer = Peer::try_connect(bind)?;
        let mut batch = Vec::new();
        for id in 0..16u8 {
            batch.extend([id; 4096].try_masked(0x2, true)?);
        }
        let large: Vec<_> = (0..65536).map(|index| (index % 251) as u8).collect();
        batch.extend(large[..32768].try_masked(0x2, false)?);
        batch.extend(b"between".try_masked(0x9, true)?);
        batch.extend(large[32768..].try_masked(0x0, true)?);
        batch.extend([3, 232].try_masked(0x8, true)?);
        peer.try_send(&batch)?;
        assert_eq!(peer.stream().peek(&mut [0])?, 1);
        for id in 0..16u8 {
            peer.try_frame(0x2, &[id; 4096])?;
        }
        peer.try_frame(0xa, b"between")?;
        peer.try_frame(0x2, &large)?;
        peer.try_close(1000)
    })
}

#[test]
fn amplifies_once() -> Result<(), Failure> {
    let reply = vec![0xa7; 64 * 1024];
    Echo::try_run(65, Some(&reply), None, |bind| {
        let mut peer = Peer::try_connect(bind)?;
        let mut batch = Vec::new();
        for id in 0..64u8 {
            batch.extend([id].try_masked(0x2, true)?);
        }
        peer.try_send(&batch)?;
        assert_eq!(peer.stream().peek(&mut [0])?, 1);
        peer.try_send(&[64].try_masked(0x2, true)?)?;
        peer.stream().shutdown(Shutdown::Write)?;
        for _ in 0..65 {
            peer.try_frame(0x2, &reply)?;
        }
        peer.try_eof()
    })
}

#[test]
fn reply_precedes_eof() -> Result<(), Failure> {
    for (request, reply) in [(1, 32), (128 * 1024, 32), (128 * 1024, 128 * 1024)] {
        let payload = vec![0xa7; reply];
        let seen = Scenario {
            repeat: Some(&payload),
            stop: true,
            ..Default::default()
        }
        .try_run(|bind| {
            let mut peer = Peer::try_connect(bind)?;
            peer.try_send(&vec![0x5a; request].try_masked(0x2, true)?)?;
            peer.try_frame(0x2, &payload)?;
            peer.try_eof()
        })?;
        assert_eq!(seen.calls, 1);
        assert!(seen.failures.is_empty(), "{:?}", seen.failures);
    }
    Ok(())
}

#[test]
fn fault_survives_eof() -> Result<(), Failure> {
    let fault = inbound::Fault::Mask {
        expected: inbound::Mask::Masked,
        actual: inbound::Mask::Clear,
    };
    let payload = vec![0xa7; REPLY];
    let ping = [0x5a; 125];
    let mut batch = b"start".try_masked(0x2, true)?;
    let wire = ping.try_masked(0x9, true)?;
    for _ in 0..129 {
        batch.extend_from_slice(&wire);
    }
    batch.extend_from_slice(b"\x81\x00");
    for (len, expected) in [(batch.len(), Some(fault)), (batch.len() - 1, None)] {
        let seen = Scenario {
            plan: Plan::held::<1>(1024),
            repeat: Some(&payload),
            ..Default::default()
        }
        .try_run(|bind| {
            let mut peer = Peer::try_connect(bind)?;
            peer.try_send(&batch[..len])?;
            peer.stream().shutdown(Shutdown::Write)?;
            peer.try_frame(0x2, &payload)?;
            for _ in 0..129 {
                peer.try_frame(0xa, &ping)?;
            }
            if expected.is_some() {
                peer.try_close(1002)?;
            }
            peer.try_eof()
        })?;
        assert_eq!(seen.calls, 1);
        match (seen.failures.as_slice(), expected) {
            ([server::Error::Frame(actual)], Some(expected)) => assert_eq!(*actual, expected),
            ([], None) => {}
            (failures, _) => panic!("original frame fault once: {failures:?}"),
        }
    }
    Ok(())
}

#[test]
fn opening_survives_eof() -> Result<(), Failure> {
    let payload = vec![0xa7; REPLY];
    for (request, reject) in [
        (BAD_KEY, true),
        (&BAD_KEY[..BAD_KEY.len() - 2], true),
        (&BAD_KEY[..4], false),
    ] {
        let seen = Scenario {
            plan: Plan {
                head: Duration::from_secs(1),
                ..Plan::held::<2>(256 * 1024)
            },
            repeat: Some(&payload),
            ..Default::default()
        }
        .try_run(|bind| {
            let mut held = Peer::try_hold(bind)?;
            let mut peer = Peer::try_new(bind)?;
            peer.try_send(request)?;
            peer.stream().shutdown(Shutdown::Write)?;
            held.try_bytes(&payload)?;
            if reject {
                peer.try_bytes(server::Response::REJECTION)?;
            }
            peer.try_eof()
        })?;
        assert_eq!((seen.probe.inputs, seen.calls), (1, 1));
        assert!(seen.failures.is_empty(), "{:?}", seen.failures);
        let notes = seen.probe.diagnostics;
        if reject {
            assert_eq!(notes, ["Upgrade(Key(Length { actual: 3 }))"]);
        } else {
            assert!(notes.is_empty(), "{notes:?}");
        }
    }
    Ok(())
}

#[test]
fn absolute_open_deadline() -> Result<(), Failure> {
    let payload = vec![0xa7; REPLY];
    let seen = Scenario {
        plan: Plan {
            head: Duration::from_millis(250),
            ..Plan::held::<4>(256 * 1024)
        },
        repeat: Some(&payload),
        ..Default::default()
    }
    .try_run(|bind| {
        let mut active = Peer::try_hold(bind)?;
        let pending = Peer::try_new(bind)?;
        let mut slow = pending.stream();
        let blocked = Peer::try_new(bind)?;
        blocked.try_send(OPENING)?;
        slow.set_read_timeout(Some(Duration::from_millis(20)))?;
        slow.write_all(b"GET / HTTP/1.1\r\nHost: ")?;
        let started = Instant::now();
        loop {
            assert!(started.elapsed() < WAIT, "absolute deadline");
            match slow.read(&mut [0; 1]) {
                Ok(0) => break,
                Ok(_) => panic!("incomplete opening has no response"),
                Err(error)
                    if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) =>
                {
                    match slow.write_all(b"x") {
                        Ok(()) => {}
                        Err(error)
                            if matches!(
                                error.kind(),
                                ErrorKind::BrokenPipe | ErrorKind::ConnectionReset
                            ) =>
                        {
                            break;
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
                Err(error) if error.kind() == ErrorKind::ConnectionReset => break,
                Err(error) => return Err(error.into()),
            }
        }
        blocked.try_eof()?;
        active.try_bytes(&payload)?;
        Ok(())
    })?;
    assert_eq!(seen.calls, 1);
    assert!(seen.failures.is_empty(), "{:?}", seen.failures);
    let notes = seen.probe.diagnostics;
    assert!(notes.is_empty(), "{notes:?}");
    Ok(())
}

#[test]
fn bounds_open_retention() -> Result<(), Failure> {
    const LIMIT: usize = 16 * 1024;
    let payload = vec![0xa7; REPLY];
    let mut valid = <[u8]>::padded(0);
    valid.extend([0x5a; 32 * 1024].try_masked(0x2, true)?);
    let over = <[u8]>::padded(1);
    for (length, split) in [(LIMIT, 1), (LIMIT, 2), (LIMIT, 3), (LIMIT + 1, 1)] {
        let accepted = length == LIMIT;
        let seen = Scenario {
            plan: Plan::held::<2>(256 * 1024),
            repeat: Some(&payload),
            ..Default::default()
        }
        .try_run(|bind| {
            let mut held = Peer::try_hold(bind)?;
            let mut peer = Peer::try_new(bind)?;
            let request = if accepted { &valid } else { &over };
            peer.try_send(&request[..length - split])?;
            thread::sleep(Duration::from_millis(50));
            peer.try_send(&request[length - split..])?;
            let _ = peer.stream().shutdown(Shutdown::Write);
            held.try_bytes(&payload)?;
            if accepted {
                peer.try_bytes(ACCEPTED)?;
                peer.try_frame(0x2, &payload)?;
            } else {
                peer.try_bytes(
                    b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )?;
            }
            peer.try_eof()
        })?;
        assert_eq!(seen.calls, 1 + usize::from(accepted));
        assert!(seen.failures.is_empty(), "{:?}", seen.failures);
        let notes = seen.probe.diagnostics;
        assert!(notes.is_empty(), "{notes:?}");
    }
    Ok(())
}
