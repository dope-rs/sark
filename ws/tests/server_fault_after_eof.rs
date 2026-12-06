use common::server::Plan;
use dope::core::dope_sys::io::reactor::event::Reclaimed;
use dope_test::reclaim::Events;
use sark_ws::fragment::Utf8;
use std::{
    cell::Cell,
    io::{Read as _, Write as _},
    net::{Shutdown, TcpStream},
    os::fd::AsFd as _,
    time::Duration,
};

use dope::core::{
    Backend,
    dope_sys::io::socket::option::{Kind, Source as _, Value},
    io::socket::{Listener, option},
};
use dope_test::{
    alloc::Tracker,
    fibers,
    harness::{GUARD, scenario::process::Deadline, signals::LocalGate},
};
use o3::buffer::{resident, segments, storage, write};
use sark_core::duplex::Session as _;
use sark_http::h1::head::{Boundary, ParseError};
use sark_ws::{
    inbound,
    server::{self, app::App},
};

pub mod common;

use common::{
    echo::{Echo, OPENING},
    peer::{self, Peer as _},
    protocol::Payload as _,
    server::eof,
    upgrade::server::try_padded,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn fault_precedes_close() {
    let fault = inbound::Fault::CloseText(Utf8 {
        valid: 0,
        error: Some(1),
    });
    let wire = [3, 232, 0xff].try_masked(0x8, true).expect("close");
    for (retry, split) in [(false, 0), (true, 0), (true, 1)] {
        let calls = Cell::new(0);
        let failure = Cell::new(None);
        let sink = Echo {
            calls: &calls,
            repeat: None,
            activity: &|_| {},
            failed: &|error| {
                let server::Error::Frame(error) = error else {
                    panic!("original frame fault: {error:?}");
                };
                assert_eq!(failure.replace(Some(error)), None);
            },
        };
        let mut session = server::Session::new(sink, 1024, 1024);
        let mut scratch = Vec::new();
        let mut bytes = [0; 3];
        let mut output = write::raw::Slice::new(&mut bytes);
        for chunk in [&wire[..split], &wire[split..]] {
            let input = storage::Shared::try_copy(chunk).expect("frame owner");
            if let Some(input) =
                segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(input))
            {
                let _ = session.receive(input, output.reborrow(), &mut scratch, &mut None);
            }
        }
        assert!(output.is_empty());
        assert_eq!(failure.get(), Some(fault));
        if retry {
            let mut output = [0; 4];
            let mut writer = write::raw::Slice::new(&mut output);
            let _ = session.activate(writer.reborrow(), &mut scratch, &mut None);
            assert_eq!(writer.len(), 4);
            assert_eq!(output, [0x88, 0x02, 0x03, 0xef]);
        }
        drop(session);
    }
}

#[test]
fn fault_survives_eof() {
    let fault = inbound::Fault::Mask {
        expected: inbound::Mask::Masked,
        actual: inbound::Mask::Clear,
    };
    for (tail, expected) in [(b"\x81\x00".as_slice(), Some(fault)), (b"\x81", None)] {
        Deadline::with(Duration::from_secs(30), |_| {
            let bound = Listener::bind(([127, 0, 0, 1], 0).into()).expect("listener");
            let bind = bound.local_addr();
            let calls = Cell::new(0);
            let failure = Cell::new(None);
            let payload = vec![0xa7; 4 * 1024 * 1024];
            let sink = Echo {
                calls: &calls,
                repeat: Some(&payload),
                activity: &|_| {},
                failed: &|error| {
                    let error = match error {
                        server::Error::Frame(error) => Ok(error),
                        error => Err(error),
                    }
                    .expect("original frame fault");
                    assert_eq!(failure.replace(Some(error)), None);
                },
            };
            let plan = Plan::try_direct(
                bind,
                1,
                option::Buffer::try_from(1024_usize).expect("buffer"),
            )
            .expect("listener plan");
            let mut reports = Events::default();
            plan.run(
                App::new(sink, "/".into(), 16 * 1024 * 1024, 16 * 1024 * 1024),
                bound,
                (),
                |app, _wait| {
                    let mut socket = TcpStream::try_socket(bind).expect("connection");
                    socket
                        .set_write_timeout(Some(GUARD))
                        .expect("input deadline");
                    socket.write_all(OPENING).expect("opening");
                    socket.set_nonblocking(true).expect("nonblocking peer");
                    let mut buffered = Vec::new();
                    buffered = TcpStream::try_poll(app, &mut || socket.try_upgrade(&mut buffered))
                        .expect("upgrade");
                    let ping = [0x5a; 125];
                    let mut batch = b"start".try_masked(0x2, true).expect("request");
                    for _ in 0..129 {
                        batch.extend(ping.try_masked(0x9, true).expect("ping"));
                    }
                    batch.extend_from_slice(tail);
                    socket.set_nonblocking(false).expect("bounded batch");
                    socket.write_all(&batch).expect("request and controls");
                    socket.shutdown(Shutdown::Write).expect("peer EOF");
                    socket.set_nonblocking(true).expect("nonblocking peer");
                    assert_eq!(
                        TcpStream::try_poll(app, &mut || { socket.try_next(&mut buffered) })
                            .expect("large response"),
                        (0x2, vec![0xa7; 4 * 1024 * 1024])
                    );
                    for _ in 0..129 {
                        assert_eq!(
                            TcpStream::try_poll(app, &mut || { socket.try_next(&mut buffered) })
                                .expect("ordered pong"),
                            (0xa, ping.to_vec())
                        );
                    }
                    if expected.is_some() {
                        assert_eq!(
                            TcpStream::try_poll(app, &mut || { socket.try_next(&mut buffered) })
                                .expect("protocol close"),
                            (0x8, 1002u16.to_be_bytes().to_vec())
                        );
                    }
                    assert!(buffered.is_empty());
                    assert_eq!(
                        TcpStream::try_poll(app, &mut || {
                            socket.read(&mut [0; 1]).map_err(peer::Read::Io)
                        })
                        .expect("server EOF"),
                        0
                    );
                },
                &mut reports,
                |native| assert!(matches!(&native, Ok(Ok((Ok(()), None)))), "{native:?}"),
            );
            assert!(
                reports
                    .0
                    .iter()
                    .all(|event| matches!(event, Reclaimed::Shutdown)),
                "{:?}",
                reports.0
            );
            assert_eq!(calls.get(), 1);
            assert_eq!(failure.get(), expected);
        })
        .expect("server execution");
    }
}

#[test]
fn overflow_survives_eof() {
    for upgraded in [true, false] {
        let length = if upgraded {
            16 * 1024 * 1024 + 64 * 1024 + 1
        } else {
            16 * 1024 + 1
        };
        Deadline::with(Duration::from_secs(30), |_| {
            let bound = Listener::bind(([127, 0, 0, 1], 0).into()).expect("listener");
            let bind = bound.local_addr();
            let calls = Cell::new(0);
            let failure = Cell::new(None);
            let observed = LocalGate::new();
            let ended = || observed.handle().hit();
            let payload = vec![0xa7; 4 * 1024 * 1024];
            let sink = Echo {
                calls: &calls,
                repeat: Some(&payload),
                activity: &|_| {},
                failed: &|error| {
                    assert!(
                        failure.replace(Some(error)).is_none(),
                        "failure delivered once"
                    );
                    ended();
                },
            };
            let app = eof::Observed {
                inner: App::new(sink, "/".into(), 16 * 1024 * 1024, 16 * 1024 * 1024),
                ended: Some(&ended),
                received: None,
            };
            let plan = Plan::try_direct(
                bind,
                2,
                option::Buffer::try_from(256 * 1024_usize).expect("buffer"),
            )
            .expect("listener plan");
            let mut reports = Events::default();
            plan.run(
                app,
                bound,
                (),
                |app, _wait| {
                    let held = TcpStream::try_socket(bind).expect("held connection");
                    let mut socket = TcpStream::try_socket(bind).expect("input connection");
                    let mut response = Vec::new();
                    let mut buffered = Vec::new();
                    for (mut stream, pending, upgrade) in [
                        (&held, &mut response, true),
                        (&socket, &mut buffered, upgraded),
                    ] {
                        if upgrade {
                            stream
                                .set_write_timeout(Some(GUARD))
                                .expect("input deadline");
                            stream.write_all(OPENING).expect("opening");
                        }
                        stream.set_nonblocking(true).expect("nonblocking peer");
                        if upgrade {
                            *pending =
                                TcpStream::try_poll(app, &mut || stream.try_upgrade(pending))
                                    .expect("upgrade");
                        }
                    }
                    Backend::set(held.as_fd(), Kind::RecvBuffer, &Value::new(256 * 1024))
                        .expect("bounded receive window");
                    assert!(response.is_empty());
                    TcpStream::try_write(
                        app,
                        &held,
                        &b"start".try_masked(0x2, true).expect("request"),
                    )
                    .expect("start held response");
                    let mut header = (&held).take(10);
                    TcpStream::try_poll(app, &mut || {
                        header.read_to_end(&mut response).map_err(peer::Read::Io)
                    })
                    .expect("held frame header");
                    assert_eq!(response, [0x82, 127, 0, 0, 0, 0, 0, 64, 0, 0]);

                    let input = if upgraded {
                        vec![0; length]
                    } else {
                        let mut input = try_padded(5).expect("padded opening");
                        input.truncate(length);
                        input
                    };
                    TcpStream::try_write(app, &socket, &input)
                        .expect("overflow the blocked accumulator");
                    let end = socket.shutdown(Shutdown::Write);
                    if upgraded {
                        end.expect("input EOF");
                    }
                    fibers::TEST
                        .try_wait(app, &observed.handle(), 1)
                        .expect("input settled before releasing output");

                    assert_eq!(
                        TcpStream::try_poll(app, &mut || held.try_next(&mut response))
                            .expect("held response"),
                        (0x2, vec![0xa7; 4 * 1024 * 1024])
                    );
                    if upgraded {
                        assert_eq!(
                            TcpStream::try_poll(app, &mut || { socket.try_next(&mut buffered) })
                                .expect("message-too-big close"),
                            (0x8, 1009u16.to_be_bytes().to_vec())
                        );
                    } else {
                        let (head, tail) = TcpStream::try_poll(app, &mut || {
                            socket.try_head(&mut buffered).map_err(peer::Read::Io)
                        })
                        .expect("deferred opening rejection");
                        assert!(head.starts_with(b"HTTP/1.1 400 Bad Request\r\n"));
                        assert!(tail.is_empty());
                    }
                    assert!(buffered.is_empty());
                    assert_eq!(
                        TcpStream::try_poll(app, &mut || {
                            socket.read(&mut [0; 1]).map_err(peer::Read::Io)
                        })
                        .expect("server EOF"),
                        0
                    );
                },
                &mut reports,
                |native| assert!(matches!(&native, Ok(Ok((Ok(()), None)))), "{native:?}"),
            );
            assert!(
                reports
                    .0
                    .iter()
                    .all(|event| matches!(event, Reclaimed::Shutdown)),
                "{:?}",
                reports.0
            );
            assert_eq!(calls.get(), 1);
            let failure = failure.take();
            if upgraded {
                let error = match failure {
                    Some(server::Error::Capacity(error)) => error,
                    error => panic!("exact accumulator overflow: {error:?}"),
                };
                let (required, capacity) = error.into_parts();
                assert_eq!(required.get(), capacity + 1);
            } else {
                assert!(
                    matches!(
                        &failure,
                        Some(server::Error::Open(ParseError::Boundary(Boundary::TooLarge {
                            actual,
                            limit,
                        }))) if *actual == length && *limit == 16 * 1024
                    ),
                    "exact opening overflow: {failure:?}"
                );
            }
        })
        .expect("server execution");
    }
}
