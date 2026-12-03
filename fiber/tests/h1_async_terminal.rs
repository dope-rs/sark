use dope::core::executor::{Build as _, session::Session};
use std::convert::Infallible;
pub mod common;

use o3::base::Either;
use sark_fiber::server::Serve as _;
use std::{
    cell::Cell,
    io::{Read, Write},
    net::TcpStream,
    time::Duration,
};

use common::{
    h1::terminal::{__W, App, CASES},
    server::{
        self, Plan,
        accept::{Listener as _, Listeners},
    },
};

#[test]
fn terminal_stops_pipeline() {
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| {
            let calls = Cell::new(0);
            App::serve(
                plan.with_bound(listener),
                context,
                __W(&calls),
                sark_fiber::Config::new(server::MAX_CONNECTIONS),
                &mut (),
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("server execution");
            assert_eq!(
                calls.get(),
                1,
                "only the successful response resumes ingress"
            );
            Ok::<(), Infallible>(())
        },
        |address| {
            for (request, status, count) in CASES {
                let mut socket = TcpStream::connect(address).expect("connect");
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .expect("timeout");
                socket.write_all(request).expect("pipeline");
                let mut response = Vec::new();
                socket.read_to_end(&mut response).expect("closed response");
                assert!(response.starts_with(status), "{response:?}");
                assert_eq!(
                    response
                        .windows(b"HTTP/1.1".len())
                        .filter(|bytes| *bytes == b"HTTP/1.1")
                        .count(),
                    count,
                );
            }
        },
    )
    .expect("pair");
}

#[test]
#[ignore = "requires Linux native listener shutdown"]
fn accept_failure_finishes() {
    use std::{convert::Infallible, net::SocketAddr, os::fd::AsFd as _};

    use dope::{
        core::{
            Backend, Errno,
            client::provider,
            dope_sys::io::{
                file::Dir,
                socket::{How, Socket as _},
            },
            io::{event::net::accept, socket::Listener},
        },
        manifold::network::listener::{AcceptError, ExecutionError},
        runtime::process::control,
    };
    use dope_test::harness::{
        GUARD,
        scenario::{
            process::Deadline,
            run::{Entry, Task as _},
        },
    };

    assert_eq!(
        std::env::consts::OS,
        "linux",
        "listener shutdown requires Linux"
    );
    let listener = Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let fault = {
        let mut fds = Dir::<Backend>::open::<Errno>(c"/proc/self/fd").expect("process descriptors");
        fds.entries()
            .1
            .try_dup(listener.local_addr())
            .expect("fault descriptor")
    };
    let plan = Plan::new(listener.local_addr(), Duration::from_secs(10)).build();
    Deadline::with(GUARD, |_| {
        let (main, worker) = control::Main::try_pair().expect("worker lifecycle");
        let ((), served) = Entry(move || {
            worker.run(|context| {
                let calls = Cell::new(0);
                let result = App::serve(
                    plan.with_bound(listener),
                    context,
                    __W(&calls),
                    sark_fiber::Config::new(server::MAX_CONNECTIONS),
                    &mut (),
                );
                assert!(matches!(
                    result,
                    Err(provider::Error::Output(ExecutionError::Accept {
                        cause: AcceptError::Completion(accept::Failure::Syscall(error)),
                        drive: None,
                    })) if error == Errno::INVALID_ARGUMENT
                ));
                Ok::<(), Infallible>(())
            })
        })
        .with(|| {
            main.wait_ready(GUARD).expect("installed server");
            Backend::shutdown::<Errno>(fault.as_fd(), How::READ).expect("stop native listener");
            main.wait_done(GUARD)
                .expect("finish before external shutdown");
        })
        .expect("server worker");
        std::assert_matches!(served, control::Outcome::Done(()));
    })
    .expect("terminal server deadline");
}

#[test]
#[ignore = "requires Linux native listener shutdown"]
fn observes_both_listeners() {
    use std::{net::SocketAddr, ops::ControlFlow, os::fd::AsFd as _};

    use common::h2::{server::CONFIG, tls};
    use dope::core::dope_sys::io::{
        file::Dir,
        socket::{How, Socket as _},
    };
    use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
    use dope::core::driver::settings::claim::Needs;
    use dope::core::executor::task::{self, PollFn, race::Race};
    use dope::core::io::Reclaimed;
    use dope::core::io::event::batch::Flow;
    use dope::core::io::event::net::accept;
    use dope::core::io::socket::Listener;
    use dope::core::{Backend, Errno};
    use dope::manifold::network::listener::config::Prepared;
    use dope::manifold::network::listener::{AcceptError, Domain, Watch};
    use dope::manifold::network::wire;
    use dope::manifold::timing::interval::Interval;
    use dope::runtime::random::HashState;
    use dope_test::harness::{GUARD, scenario::process::Deadline};
    use dope_test::reclaim::Reports;
    use o3::base::cell::region::Token;
    use sark_core::life::mode::Disabled;
    use sark_h1::server::{date, run::Root};
    use sark_h2::server::{
        runtime,
        task::{service, timers},
    };

    assert_eq!(std::env::consts::OS, "linux");
    for selected in 0..2 {
        Deadline::with(GUARD, |_| {
            let first =
                Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("first listener");
            let second =
                Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("second listener");
            let address = if selected == 0 {
                first.local_addr()
            } else {
                second.local_addr()
            };
            let mut fault = Some({
                let mut fds =
                    Dir::<Backend>::open::<Errno>(c"/proc/self/fd").expect("process descriptors");
                fds.entries().1.try_dup(address).expect("fault descriptor")
            });
            let first = Plan::new(first.local_addr(), Duration::from_secs(10))
                .build()
                .with_bound(first);
            let second = runtime::Plan::<KeyTag<2>>::new(
                Prepared {
                    bind: second.local_addr(),
                    ..tls::LISTENER
                },
                tls::RECEIVE,
                CONFIG,
            )
            .map(|plan| plan.with_bound(second))
            .expect("H2 plan");
            let profile = first.config();
            let clock = date::Clock::new().expect("Date clock");
            let layout = Needs::from_tree(&(&first, &second))
                .and_then(|needs| needs.apply_to(profile))
                .expect("combined claims");
            let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
            let calls = Cell::new(0);
            let state = __W(&calls);
            ().run(
                layout,
                (),
                (),
                &mut reports,
                |(), _, session| {
                    let mut h1_watch = Watch::new();
                    let mut h2_watch = Watch::new();
                    let done = Token::scope(|h1_brand| {
                        Token::scope(|h2_brand| {
                            let (install, deadline) = first.into_install(wire::Identity);
                            let hash = HashState::new(&session.driver(), Domain::for_listener(0));
                            let prepared = install
                                .prepare(hash, &mut session.driver())
                                .expect("H1 storage");
                            let h1_app = App::try_new::<wire::Identity, KeyTag<0>, _, _>(
                                h1_brand,
                                &state,
                                sark_fiber::Config::new(server::MAX_CONNECTIONS),
                                Disabled,
                                prepared.binding(session.driver().driver_ref()),
                                deadline,
                                &clock,
                            )
                            .expect("H1 application");
                            let (h1_sink, mut h1_wait) = h1_watch.split();
                            let native = prepared
                                .build(h1_app, h1_sink, &mut session.driver())
                                .expect("H1 listener");
                            let date = Interval::<KeyTag<1>>::every_second(&mut session.driver())
                                .expect("Date interval");
                            let first = Root::new(native, &clock, date);
                            let hash = HashState::new(&session.driver(), Domain::for_listener(2));
                            let prepared = second
                                .tasks(1)
                                .prepare_in(wire::Identity, hash, &mut session.driver())
                                .expect("H2 storage");
                            let prepared = prepared
                                .try_config(timers::Disabled, service::Native::new())
                                .expect("H2 protocol and retention");
                            let h2_app = App::try_h2::<wire::Identity, KeyTag<2>>(
                                h2_brand,
                                &state,
                                sark_fiber::Config::new(1),
                                prepared.binding(session.driver().driver_ref()),
                            )
                            .expect("H2 application");
                            let (h2_sink, mut h2_wait) = h2_watch.split();
                            let second = prepared
                                .build(h2_app, h2_sink, &mut session.driver())
                                .expect("H2 listener");
                            let h1_wait =
                                PollFn::new(move |cx| h1_wait.poll(cx.as_ref().completion()));
                            let h2_wait = PollFn::new(move |cx| {
                                let result = h2_wait.poll(cx.as_ref().completion());
                                if let Some(fault) = fault.take() {
                                    Backend::shutdown::<Errno>(fault.as_fd(), How::READ)
                                        .expect("stop selected listener");
                                }
                                result
                            });
                            Session::run(session, Listeners::new(first, second), |app| {
                                app.drive_until(Race::new(h1_wait, h2_wait))
                            })
                        })
                    });
                    let result = done
                        .as_ref()
                        .map_err(|error| error.cause())
                        .expect("combined session retirement");
                    let (observed, cause) = match result.as_ref().expect("drive") {
                        ControlFlow::Break(Either::Left(cause)) => (0, cause),
                        ControlFlow::Break(Either::Right(cause)) => (1, cause),
                        ControlFlow::Continue(_) => panic!("unexpected shutdown"),
                    };
                    assert_eq!(observed, selected);
                    assert!(matches!(cause,
                        AcceptError::Completion(accept::Failure::Syscall(error))
                            if *error == Errno::INVALID_ARGUMENT
                    ));
                    let watches = [&h1_watch, &h2_watch];
                    assert!(matches!(watches[selected].error(),
                        Some(AcceptError::Completion(accept::Failure::Syscall(error)))
                            if error == Errno::INVALID_ARGUMENT
                    ));
                    assert!(watches[1 - selected].error().is_none());
                },
                |native| native.expect("combined driver"),
            );
            let route = [<KeyTag<0> as Tag>::ROUTE, <KeyTag<2> as Tag>::ROUTE][selected];
            let events = reports.events().expect("reclaimed resources");
            assert!(!events.is_empty(), "{reports:?}");
            assert!(
                events.iter().all(|event| matches!(
                    event,
                    Reclaimed::AcceptRoute {
                        target,
                        cause: accept::Failure::Syscall(error),
                        flow: Flow::Last,
                    } if target.route() == route && *error == Errno::INVALID_ARGUMENT
                )),
                "{reports:?}"
            );
        })
        .expect("combined listener deadline");
    }
}
