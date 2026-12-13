use crate::common::Probe as _;
use dope::{core::dope_sys::thread, runtime::process};
use dope_fiber::session::Drive as _;
use dope_test::{reclaim::Events, turn};
use std::{
    io::{Read as _, Write as _},
    net::TcpListener,
    pin::pin,
    task::Poll,
};

use crate::common::support::ws::{
    app::{
        self,
        closing::{Closing, Open},
    },
    client::topology,
    peer::Peer as _,
};
use dope_fiber::task::{PollFn, Task, context::Context};
use dope_test::harness::signals::Progress as _;
use sark_fiber::exec;
use sark_ws::{
    client::{self, mode},
    inbound::Close,
};

#[test]
fn close_seals_generation() {
    for direct in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind peer");
        let address = listener.local_addr().expect("peer address");
        let peer = move || {
            let (mut stream, _) = listener.accept().expect("accept client");
            app::Upgrade::new(&stream).try_open().expect("upgrade");
            let mut frames = Vec::new();
            let (fin, opcode, payload) = stream.try_client(&mut frames).expect("client close");
            assert_eq!((fin, opcode, payload.len()), (true, 8, 0));
            stream
                .write_all(b"\x89\x04ping")
                .expect("ping closing client");
            assert_eq!(
                stream.try_client(&mut frames).expect("closing pong"),
                (true, 0xa, b"ping".to_vec())
            );
            stream.write_all(b"\x88\x00").expect("acknowledge close");
            stream.read_to_end(&mut frames).expect("closed transport");
            assert!(
                frames.is_empty(),
                "no data or duplicate close follows close"
            );
            if !direct {
                let (mut stream, _) = listener.accept().expect("accept next generation");
                app::Upgrade::new(&stream)
                    .try_open()
                    .expect("second upgrade");
                let (opcode, payload) = stream.try_next(&mut frames).expect("next generation data");
                assert_eq!((opcode, payload.len()), (1, 4));
                stream
                    .write_all(b"\x88\x00")
                    .expect("finish next generation");
                stream
                    .read_to_end(&mut frames)
                    .expect("retire next generation");
            }
        };
        thread::Join::scope(peer, process::STACK, |_| {
            let close = Close::parse(&[]).expect("empty close");
            let sink = Closing {
                open: if direct {
                    Open::Close(close)
                } else {
                    Open::Wait
                },
                ..Closing::default()
            };
            let config = client::Config::new("localhost", "/").expect("config");
            topology::Plan::new(address, config, 1, 1)
                .enter::<_, mode::Egress, _>(
                    &sink,
                    |app| {
                        turn::TEST
                            .try_wait(app, &sink.opened.handle(), 1)
                            .expect("open driver");
                        let handle = app.root_client();
                        if !direct {
                            let mut close = pin!(Task::new(exec::Task(handle.close(close))));
                            let mut send = handle.try_driver().expect("exclusive sender");
                            app.drive(
                                (),
                                PollFn::new(|cx: &mut Context<'_, '_>| {
                                    match cx.poll(close.as_mut()) {
                                        Poll::Pending => return Poll::Pending,
                                        Poll::Ready(result) => result.expect("WebSocket operation"),
                                    }
                                    let wake = cx.completion();
                                    assert!(matches!(
                                        send.poll_text(cx.region_token(), "late", wake),
                                        Poll::Ready(Err(client::Error::Closing))
                                    ));
                                    Poll::Ready(())
                                }),
                            )
                            .expect("close driver");
                        }
                        let closed = sink.closed.handle();
                        turn::TEST.try_wait(app, &closed, 1).expect("close driver");
                        if !direct {
                            turn::TEST
                                .try_run(app, exec::Task(handle.wait_active()))
                                .expect("WebSocket operation")
                                .as_ref()
                                .map_err(|cause| cause.cause())
                                .expect("WebSocket wait");
                            app.drive((), exec::Task(handle.send_text("next")))
                                .expect("next generation driver")
                                .expect("WebSocket operation");
                            turn::TEST
                                .try_wait(app, &closed, 2)
                                .expect("next close driver");
                        }
                    },
                    &mut Events::default(),
                )
                .expect("WebSocket operation");
            assert_eq!(sink.messages.handle().hits(), 1);
        })
        .expect("peer");
    }
}

#[test]
fn close_rejection_open() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind peer");
    let address = listener.local_addr().expect("peer address");
    let peer = move || {
        let (mut stream, _) = listener.accept().expect("accept client");
        app::Upgrade::new(&stream).try_open().expect("upgrade");
        stream.read_to_end(&mut Vec::new()).expect("retire peer");
    };
    thread::Join::scope(peer, process::STACK, |_| {
        let config = client::Config::new("localhost", "/");
        let config = config.expect("WebSocket configuration");
        let config = config.message(1).outbound(1);
        let sink = Closing {
            open: Open::Fill(Close::parse(&[]).expect("empty close")),
            ..Closing::default()
        };
        topology::Plan::new(address, config, 1, 1)
            .enter::<_, mode::Egress, _>(
                &sink,
                |app| {
                    let handle = app.root_client();
                    turn::TEST
                        .try_run(app, exec::Task(handle.wait_active()))
                        .expect("WebSocket operation")
                        .as_ref()
                        .map_err(|cause| cause.cause())
                        .expect("WebSocket wait");
                },
                &mut Events::default(),
            )
            .expect("WebSocket operation");
        assert_eq!(sink.closed.handle().hits(), 1);
        assert_eq!(sink.opened.handle().hits(), 1);
        assert_eq!(sink.messages.handle().hits(), 0);
    })
    .expect("peer");
}
