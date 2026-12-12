pub mod common;
pub mod ws;

use std::{
    io::{ErrorKind, Read as _, Write as _},
    net::{Shutdown, SocketAddr, TcpStream},
    os::fd::AsFd as _,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use dope::core::{
    Backend,
    dope_sys::io::socket::option::{Kind, Source as _, Value},
};
use dope_test::alloc::Tracker;
use sark_ws::{inbound, server};
use ws::{
    Plan, Seen,
    bytes::{Opening as _, Payload as _},
    echo::Scenario,
    peer::{BAD_KEY, OPENING, Peer as _},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

const REPLY: usize = 4 * 1024 * 1024;
const WAIT: Duration = Duration::from_secs(5);

fn held(count: usize) -> Plan {
    Plan {
        connections: count,
        held: Some(256 * 1024),
        ..Default::default()
    }
}

fn hold(bind: SocketAddr) -> (TcpStream, Vec<u8>) {
    let (mut held, mut response) = TcpStream::try_connect(bind).expect("held upgrade");
    Backend::set(held.as_fd(), Kind::RecvBuffer, &Value::new(256 * 1024))
        .expect("bounded receive window");
    held.write_all(&b"start".masked(0x2, true))
        .expect("held request");
    response.resize(10, 0);
    held.read_exact(&mut response).expect("held frame header");
    assert_eq!(response, [0x82, 127, 0, 0, 0, 0, 0, 64, 0, 0]);
    (held, response)
}

fn until(signal: &mpsc::Receiver<Seen>, fact: Seen) {
    loop {
        if signal.recv_timeout(WAIT).expect("server signal") == fact {
            return;
        }
    }
}

#[test]
fn reply_precedes_eof() {
    for (request, reply) in [(1, 32), (128 * 1024, 32), (128 * 1024, 128 * 1024)] {
        let payload = vec![0xa7; reply];
        Scenario {
            repeat: Some(&payload),
            stop: true,
            ..Default::default()
        }
        .run(
            None,
            |seen| {
                assert_eq!(seen.calls, 1);
                assert!(seen.failures.is_empty(), "{:?}", seen.failures);
            },
            |bind| {
                let (mut socket, mut buffered) = TcpStream::try_connect(bind).expect("upgrade");
                socket
                    .write_all(&vec![0x5a; request].masked(0x2, true))
                    .expect("request write");
                assert_eq!(
                    socket.try_next(&mut buffered).expect("final response"),
                    (0x2, vec![0xa7; reply])
                );
                assert!(buffered.is_empty());
                assert_eq!(socket.read(&mut [0; 1]).expect("server EOF"), 0);
            },
        );
    }
}

#[test]
fn fault_survives_eof() {
    let fault = inbound::Fault::Mask {
        expected: inbound::Mask::Masked,
        actual: inbound::Mask::Clear,
    };
    let payload = vec![0xa7; REPLY];
    for (tail, expected) in [(b"\x81\x00".as_slice(), Some(fault)), (b"\x81", None)] {
        Scenario {
            plan: Plan {
                connections: 1,
                held: Some(1024),
                ..Default::default()
            },
            repeat: Some(&payload),
            ..Default::default()
        }
        .run(
            None,
            move |seen| {
                assert_eq!(seen.calls, 1);
                match (seen.failures.as_slice(), expected) {
                    ([server::Error::Frame(actual)], Some(expected)) => {
                        assert_eq!(*actual, expected)
                    }
                    ([], None) => {}
                    (failures, _) => panic!("original frame fault once: {failures:?}"),
                }
            },
            |bind| {
                let (mut socket, mut buffered) = TcpStream::try_connect(bind).expect("upgrade");
                let ping = [0x5a; 125];
                let mut batch = b"start".masked(0x2, true);
                for _ in 0..129 {
                    batch.extend(ping.masked(0x9, true));
                }
                batch.extend_from_slice(tail);
                socket.write_all(&batch).expect("request and controls");
                socket.shutdown(Shutdown::Write).expect("peer EOF");
                assert_eq!(
                    socket.try_next(&mut buffered).expect("large response"),
                    (0x2, vec![0xa7; REPLY])
                );
                for _ in 0..129 {
                    assert_eq!(
                        socket.try_next(&mut buffered).expect("ordered pong"),
                        (0xa, ping.to_vec())
                    );
                }
                if expected.is_some() {
                    assert_eq!(
                        socket.try_next(&mut buffered).expect("protocol close"),
                        (0x8, 1002u16.to_be_bytes().to_vec())
                    );
                }
                assert!(buffered.is_empty());
                assert_eq!(socket.read(&mut [0; 1]).expect("server EOF"), 0);
            },
        );
    }
}

#[test]
fn opening_survives_eof() {
    let payload = vec![0xa7; REPLY];
    for (request, reject) in [
        (BAD_KEY, true),
        (&BAD_KEY[..BAD_KEY.len() - 2], true),
        (&BAD_KEY[..4], false),
    ] {
        let (signal, seen) = mpsc::channel();
        Scenario {
            plan: Plan {
                head: Duration::from_secs(1),
                ..held(2)
            },
            repeat: Some(&payload),
            ..Default::default()
        }
        .run(
            Some(signal),
            move |seen| {
                assert_eq!(seen.calls, 1);
                assert!(seen.failures.is_empty(), "{:?}", seen.failures);
                if reject {
                    assert_eq!(seen.diagnostics, ["Upgrade(Key(Length { actual: 3 }))"]);
                } else {
                    assert!(seen.diagnostics.is_empty(), "{:?}", seen.diagnostics);
                }
            },
            |bind| {
                let (held, mut response) = hold(bind);
                let mut socket = TcpStream::try_socket(bind).expect("opening peer");
                socket.write_all(request).expect("opening request");
                socket.shutdown(Shutdown::Write).expect("opening EOF");
                until(&seen, Seen::Input);
                assert_eq!(
                    held.try_next(&mut response).expect("held response"),
                    (0x2, vec![0xa7; REPLY])
                );
                assert_eq!(
                    socket.try_all().expect("server EOF"),
                    if reject {
                        server::Response::REJECTION
                    } else {
                        b""
                    }
                );
            },
        );
    }
}

#[test]
fn absolute_open_deadline() {
    let payload = vec![0xa7; REPLY];
    Scenario {
        plan: Plan {
            connections: 4,
            head: Duration::from_millis(250),
            held: Some(256 * 1024),
        },
        repeat: Some(&payload),
        ..Default::default()
    }
    .run(
        None,
        |seen| {
            assert_eq!(seen.calls, 1);
            assert!(seen.failures.is_empty(), "{:?}", seen.failures);
            assert!(seen.diagnostics.is_empty(), "{:?}", seen.diagnostics);
        },
        |bind| {
            let (active, mut response) = hold(bind);
            let mut slow = TcpStream::try_socket(bind).expect("slow opening");
            let mut blocked = TcpStream::try_socket(bind).expect("blocked opening");
            blocked
                .write_all(OPENING)
                .expect("complete blocked opening");
            slow.set_read_timeout(Some(Duration::from_millis(20)))
                .expect("dribble interval");
            slow.write_all(b"GET / HTTP/1.1\r\nHost: ")
                .expect("incomplete head");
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
                            Err(error) => panic!("opening write: {error}"),
                        }
                    }
                    Err(error) if error.kind() == ErrorKind::ConnectionReset => break,
                    Err(error) => panic!("opening read: {error}"),
                }
            }
            assert_eq!(blocked.read(&mut [0; 1]).expect("blocked opening EOF"), 0);
            assert_eq!(
                active
                    .try_next(&mut response)
                    .expect("admitted connection outlives opening deadline"),
                (0x2, vec![0xa7; REPLY])
            );
        },
    );
}

#[test]
fn bounds_open_retention() {
    const LIMIT: usize = 16 * 1024;
    let payload = vec![0xa7; REPLY];
    for (length, split) in [(LIMIT, 1), (LIMIT, 2), (LIMIT, 3), (LIMIT + 1, 1)] {
        let accepted = length == LIMIT;
        Scenario {
            plan: held(2),
            repeat: Some(&payload),
            ..Default::default()
        }
        .run(
            None,
            move |seen| {
                assert_eq!(seen.calls, 1 + usize::from(accepted));
                assert!(seen.failures.is_empty(), "{:?}", seen.failures);
                assert!(seen.diagnostics.is_empty(), "{:?}", seen.diagnostics);
            },
            |bind| {
                let (held, mut response) = hold(bind);
                let mut socket = TcpStream::try_socket(bind).expect("opening peer");
                let mut request = <[u8]>::padded(usize::from(!accepted));
                if accepted {
                    request.extend(vec![0x5a; 32 * 1024].masked(0x2, true));
                }
                socket
                    .write_all(&request[..length - split])
                    .expect("incomplete opening prefix");
                thread::sleep(Duration::from_millis(50));
                socket
                    .write_all(&request[length - split..])
                    .expect("delimiter suffix and coalesced frame");
                let _ = socket.shutdown(Shutdown::Write);
                assert_eq!(
                    held.try_next(&mut response).expect("held response"),
                    (0x2, vec![0xa7; REPLY])
                );
                if accepted {
                    let mut tail = socket.try_upgrade(&mut Vec::new()).expect("bounded upgrade");
                    assert_eq!(
                        socket.try_next(&mut tail).expect("coalesced frame response"),
                        (0x2, vec![0xa7; REPLY])
                    );
                    assert!(tail.is_empty());
                    assert_eq!(socket.read(&mut [0; 1]).expect("server EOF"), 0);
                } else {
                    assert_eq!(
                        socket.try_all().expect("bounded rejection"),
                        b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                }
            },
        );
    }
}
