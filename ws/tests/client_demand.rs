use dope::core::platform::thread;
use dope::runtime::process;
use dope_test::fibers;
pub mod common;

use std::{
    io::{self, Read as _},
    net::TcpListener,
    task::Poll,
};

use common::{
    app::{self, borrowed::Borrowed},
    client::topology,
    peer::Peer as _,
};
use dope::core::executor::task::PollFn;
use dope_test::{
    fibers::Wait,
    harness::{observe::Trace, signals::Gate},
};
use o3::base::cell::local::Access;
use sark_ws::client::{self, mode};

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
            .try_respond(&app::Head::new(&head).try_accept().expect("first key"))
            .expect("first upgrade");
        let mut buf = Vec::new();
        for expected in [b"filler".as_slice(), b"filler", b"selected"] {
            let (_, opcode, data) = first.try_client(&mut buf).expect("selected send");
            assert_eq!((opcode, data.as_slice()), (1, expected));
        }
        app::Upgrade::new(&second)
            .try_respond(&app::Head::new(&next).try_accept().expect("second key"))
            .expect("second upgrade");
        assert_eq!(second.read(&mut [0]).expect("second retired"), 0);
        let (_, opcode, data) = first.try_client(&mut buf).expect("retained send");
        assert_eq!((opcode, data.as_slice()), (1, b"retained".as_slice()));
        listener.set_nonblocking(true).expect("inspect surplus");
        assert!(
            matches!(listener.accept(), Err(error) if error.kind() == io::ErrorKind::WouldBlock)
        );
    };

    thread::raw::scope(peer, process::STACK, |join| {
        let result = (|| {
            let events = Trace::new();
            let closed = Gate::new();
            let config = client::Config::new("localhost", "/")
                .expect("configuration")
                .message(8)
                .outbound(8);
            topology::Plan::new(address, config, 2, 1)
                .enter::<_, mode::Egress, _, _>(
                    Borrowed {
                        events: &events,
                        closed: &closed,
                        message: &|_| {},
                    },
                    |app| {
                        let handle = app.root_client();
                        let mut send = handle.try_driver().expect("exclusive sender");
                        fibers::TEST
                            .try_run(app, PollFn::new(|cx| send.poll_active(cx.completion())))
                            .expect("opening driver")
                            .expect("selected connection");
                        let mut sent = 0;
                        let mut parked = false;
                        fibers::TEST
                            .try_run(
                                app,
                                PollFn::new(|cx| {
                                    while sent < 3 {
                                        let wake = cx.completion();
                                        let data = if sent == 2 { "selected" } else { "filler" };
                                        match send.poll_text(
                                            Access::new(cx.region_token()),
                                            data,
                                            wake,
                                        ) {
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
                        assert_eq!(
                            fibers::TEST
                                .try_wait(app, &closed, 1)
                                .expect("second retirement"),
                            Wait::Reached
                        );
                        app.drive(handle.send_text("retained"))
                            .expect("send driver")
                            .expect("selected send");
                        assert_eq!(
                            fibers::TEST
                                .try_wait(app, &closed, 2)
                                .expect("peer completed send"),
                            Wait::Reached
                        );
                    },
                    &mut (),
                    |native| native.expect("native WebSocket runtime")
                    .expect("WebSocket connector")
                    .unwrap_or_else(|error| panic!("WebSocket session: {:?}", error.cause())),
                )
                .expect("client setup");
        })();
        (result, join.finish())
    })
    .expect("peer");
}
