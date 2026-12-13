use crate::common::Probe as _;
use dope::{
    core::{dope_sys::thread, executor::root::Runner as _},
    runtime::process,
};
use dope_test::{reclaim::Events, turn};
use std::{
    io::{self, Read as _},
    net::TcpListener,
    task::Poll,
};

use crate::common::support::ws::{
    app::{self, borrowed::Borrowed},
    client::{Waiters, topology},
    peer::Peer as _,
};
use dope_fiber::task::PollFn;
use dope_test::harness::{observe::Trace, signals::LocalGate};
use sark_core::manifold::client::Run;
use sark_ws::client::{self, mode};

#[test]
fn activation_frees_slot() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
    let address = listener.local_addr().expect("listener address");
    let config = client::Config::new("localhost", "/").expect("configuration");
    topology::Plan::new(address, config, 1, 1)
        .enter::<_, mode::Egress, _>(
            Borrowed {
                events: &Trace::new(),
                closed: LocalGate::new().handle(),
            },
            |app| {
                let handle = app.root_client();
                app.run_turns((), Run(Waiters(handle))).expect("activation");
            },
            &mut Events::default(),
        )
        .expect("client setup");
}

#[test]
fn selected_stops_redial() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
    let address = listener.local_addr().expect("listener address");
    let peer = move || {
        let (first, _) = listener.accept().expect("first connection");
        let head = app::Upgrade::new(&first).try_head().expect("first head");
        let (mut second, _) = listener.accept().expect("second connection");
        let next = app::Upgrade::new(&second).try_head().expect("second head");
        app::Upgrade::new(&first)
            .try_respond(&head)
            .expect("first upgrade");
        let mut buf = Vec::new();
        for expected in [b"filler".as_slice(), b"filler", b"selected"] {
            let (_, opcode, data) = first.try_client(&mut buf).expect("selected send");
            assert_eq!((opcode, data.as_slice()), (1, expected));
        }
        app::Upgrade::new(&second)
            .try_respond(&next)
            .expect("second upgrade");
        assert_eq!(second.read(&mut [0]).expect("second retired"), 0);
        let (_, opcode, data) = first.try_client(&mut buf).expect("retained send");
        assert_eq!((opcode, data.as_slice()), (1, b"retained".as_slice()));
        listener.set_nonblocking(true).expect("inspect surplus");
        assert!(
            matches!(listener.accept(), Err(error) if error.kind() == io::ErrorKind::WouldBlock)
        );
    };

    thread::Join::scope(peer, process::STACK, |_| {
        let events = Trace::new();
        let closed = LocalGate::new();
        let closed = closed.handle();
        let config = client::Config::new("localhost", "/")
            .expect("configuration")
            .message(8)
            .outbound(8);
        topology::Plan::new(address, config, 2, 1)
            .enter::<_, mode::Egress, _>(
                Borrowed {
                    events: &events,
                    closed,
                },
                |app| {
                    let handle = app.root_client();
                    let mut send = handle.try_driver().expect("exclusive sender");
                    turn::TEST
                        .try_run(app, PollFn::new(|cx| send.poll_active(cx.completion())))
                        .expect("opening driver")
                        .expect("selected connection");
                    let mut sent = 0;
                    let mut parked = false;
                    turn::TEST
                        .try_run(
                            app,
                            PollFn::new(|cx| {
                                while sent < 3 {
                                    let wake = cx.completion();
                                    let data = if sent == 2 { "selected" } else { "filler" };
                                    match send.poll_text(cx.region_token(), data, wake) {
                                        Poll::Pending => {
                                            assert_eq!(sent, 2);
                                            parked = true;
                                            return Poll::Pending;
                                        }
                                        Poll::Ready(result) => result.expect("selected send"),
                                    }
                                    sent += 1;
                                }
                                Poll::Ready(())
                            }),
                        )
                        .expect("capacity wake");
                    assert!(parked);
                    turn::TEST
                        .try_wait(app, &closed, 1)
                        .expect("second retirement");
                    app.run_turns((), Run(handle.send_text("retained")))
                        .expect("send driver")
                        .expect("selected send");
                    turn::TEST
                        .try_wait(app, &closed, 2)
                        .expect("peer completed send");
                },
                &mut Events::default(),
            )
            .expect("client setup");
    })
    .expect("peer");
}
