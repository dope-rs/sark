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
    server::{self, Plan},
};
use dope::{
    core::driver::life::{creation, domain as generation},
    runtime::executor::session::Completion,
};

#[test]
fn terminal_stops_pipeline() {
    let (pair, plan) = Plan::isolated();
    pair.run(
        |context, listener| {
            let calls = Cell::new(0);
            let result = server::try_serve::<App, _>(
                plan, context, listener, __W(&calls), server::MAX_CONNECTIONS,
            );
            assert_eq!(
                calls.get(),
                1,
                "only the successful response resumes ingress"
            );
            result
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
fn accept_failure_finishes_generated_server() {
    use std::{net::SocketAddr, os::fd::AsFd as _};

    use dope::{
        core::{
            Backend, Errno,
            dope_sys::io::socket::{How, Socket as _},
            io::{event::net::accept, socket::Listener},
        },
        manifold::network::listener::AcceptError,
        runtime::process::lifecycle,
    };
    use dope_test::harness::{
        GUARD,
        scenario::{
            process::Deadline,
            run::{Entry, Task as _},
        },
    };
    use sark_h1::server::run;

    assert_eq!(
        std::env::consts::OS,
        "linux",
        "listener shutdown requires Linux"
    );
    let listener = Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let fault = server::accept::duplicate(listener.local_addr()).expect("fault descriptor");
    let plan = Plan::new(listener.local_addr(), Duration::from_secs(10)).build();
    Deadline::with(GUARD, |_| {
        let (main, worker) = lifecycle::Main::try_pair().expect("worker lifecycle");
        let ((), served) = Entry(move || {
            worker.run(|context| {
                let calls = Cell::new(0);
                let mut attempt = creation::Attempt::new();
                let mut teardown = generation::Teardown::default();
                let mut completion = Completion::new();
                let result = match App::serve(
                    plan.with_bound(listener),
                    context,
                    __W(&calls),
                    sark_fiber::Config::new(server::MAX_CONNECTIONS),
                    &mut attempt, &mut teardown, &mut completion,
                    drop,
                ) {
                    Ok(result) => result,
                    Err(cause) => return Err(cause),
                };
                let error = result.ok().expect("native server entry")
                    .expect("server session").err().expect("terminal listener failure");
                assert!(matches!(
                    error,
                    run::ExecutionError::Accept {
                        cause: AcceptError::Completion(accept::Failure::Syscall(error)),
                        drive: None,
                    } if error == Errno::INVALID_ARGUMENT
                ));
                Ok(())
            })
        })
        .with(|| {
            main.wait_ready(GUARD).expect("installed server");
            Backend::shutdown::<Errno>(fault.as_fd(), How::READ).expect("stop native listener");
            main.wait_done(GUARD)
                .expect("finish before external shutdown");
        })
        .expect("server worker");
        std::assert_matches!(served, lifecycle::Outcome::Done(()));
    })
    .expect("terminal server deadline");
}

#[test]
#[ignore = "requires Linux native listener shutdown"]
fn observes_either_listener_on_one_driver() {
    use std::{net::SocketAddr, ops::ControlFlow, os::fd::AsFd as _};

    use dope::core::{Backend, Errno};
    use dope::core::dope_sys::io::socket::{How, Socket as _};
    use dope::core::driver::route::{KeyTag, Tag};
    use dope::core::io::Reclaimed;
    use dope::core::io::event::batch::Flow;
    use dope::core::io::event::net::accept;
    use dope::core::io::socket::Listener;
    use dope::manifold::network::listener::AcceptError;
    use dope::manifold::network::wire;
    use dope::manifold::network::wire::domain;
    use dope::runtime::executor::session;
    use dope_fiber::{
        abi::{
            self,
            race::Race,
        },
        task::{done::Once, storage::scope::Brand},
    };
    use dope_test::harness::{GUARD, scenario::process::Deadline};
    use sark_h1::server::date;

    assert_eq!(std::env::consts::OS, "linux");
    for selected in 0..2 {
        Deadline::with(GUARD, |_| {
            let first = Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
                .expect("first listener");
            let second = Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
                .expect("second listener");
            let address = if selected == 0 { first.local_addr() } else { second.local_addr() };
            let mut fault = Some(server::accept::duplicate(address).expect("fault descriptor"));
            let first = Plan::new(first.local_addr(), Duration::from_secs(10))
                .build()
                .with_bound(first);
            let second = common::h2::tls::plan(second).expect("H2 plan");
            let profile = first.config();
            let clock = date::Clock::new().expect("Date clock");
            let layout = dope::core::driver::settings::claim::Needs::from_tree(&(&first, &second))
                .and_then(|needs| needs.apply_to(profile)).expect("combined claims");
            let mut reports = dope_test::reclaim::Reports::new(
                layout, [<dope::core::driver::route::FrameworkTag<
                    dope::core::driver::route::kind::Any,
                > as Tag>::ROUTE],
            );
            let calls = Cell::new(0);
            let state = __W(&calls);
            let mut finish = session::Completion::new();
            dope_test::scope::Driver::new(layout).run(
                (),
                dope_test::scope::Run::new::<(), (), _>(|(), mut session| {
                    let mut first_watch = dope::manifold::network::listener::Watch::new();
                    let mut second_watch = dope::manifold::network::listener::Watch::new();
                    let completed = Brand::with(|first_brand| Brand::with(|second_brand| {
                        let (install, deadline) = first.into_install(domain::Local::new(wire::Identity));
                        let hash = dope::runtime::random::HashState::new(&session.driver(),
                            dope::manifold::network::listener::Domain::for_listener(0));
                        let prepared = install.prepare(hash, &mut session.driver()).expect("H1 storage");
                        let first_app = App::try_new::<wire::Identity, KeyTag<0>, _>(
                            first_brand, &state, sark_fiber::Config::new(server::MAX_CONNECTIONS),
                            prepared.binding(session.driver().driver_ref()), deadline, &clock,
                        ).expect("H1 application");
                        let (first_observer, mut first_wait) = first_watch.split();
                        let native = prepared.build(first_app, first_observer, &mut session.driver())
                            .expect("H1 listener");
                        let date = dope::manifold::timing::interval::Interval::<KeyTag<1>>::every_second(
                            &mut session.driver(),
                        ).expect("Date interval");
                        let first = sark_h1::server::run::Root::new(native, &clock, date);
                        let hash = dope::runtime::random::HashState::new(&session.driver(),
                            dope::manifold::network::listener::Domain::for_listener(2));
                        let prepared = second.tasks(1).prepare_in(
                            domain::Local::new(wire::Identity), hash, &mut session.driver(),
                        ).expect("H2 storage");
                        let prepared = prepared.try_configure(
                            sark_h2::server::task::timers::Disabled,
                            sark_h2::server::task::service::Native::new(),
                        ).expect("H2 protocol and retention");
                        let second_app = App::try_multiplexed::<wire::Identity, KeyTag<2>, _>(
                            second_brand, &state, sark_fiber::Config::new(1),
                            prepared.binding(session.driver().driver_ref()),
                        ).expect("H2 application");
                        let (second_observer, mut second_wait) = second_watch.split();
                        let second = prepared.build(second_app, second_observer, &mut session.driver())
                            .expect("H2 listener");
                        let session = match session.admit(None) {
                            Ok(session) => session,
                            Err(failed) => return failed.complete(),
                        };
                        let first_wait = abi::poll_fn(move |cx| {
                            first_wait.poll(cx.as_ref().completion())
                        });
                        let second_wait = abi::poll_fn(move |cx| {
                            let result = second_wait.poll(cx.as_ref().completion());
                            if let Some(fault) = fault.take() {
                                Backend::shutdown::<Errno>(fault.as_fd(), How::READ)
                                    .expect("stop selected listener");
                            }
                            result
                        });
                        session.drive_until(
                            server::accept::Listeners::new(first, second),
                            Once::new(Race::new(first_wait, second_wait)),
                        )
                    }));
                    let result: dope::runtime::topology::lending::Result<'_, Infallible, _> =
                        completed.finish(&mut finish);
                    let result = result.as_ref().expect("combined session retirement");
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
                    let watches = [&first_watch, &second_watch];
                    assert!(matches!(watches[selected].error(),
                        Some(AcceptError::Completion(accept::Failure::Syscall(error)))
                            if error == Errno::INVALID_ARGUMENT
                    ));
                    assert!(watches[1 - selected].error().is_none());
                }),
                |event| reports.push(event),
                |result| {
                    result.as_ref().map_err(|error| error.cause()).expect("combined driver");
                },
            );
            let route = [<KeyTag<0> as Tag>::ROUTE, <KeyTag<2> as Tag>::ROUTE][selected];
            // The consumed terminal failure also reaches the scope's mandatory observer.
            let events = reports.events().expect("reclaimed resources");
            assert!(!events.is_empty(), "{reports:?}");
            assert!(events.iter().all(|event| matches!(
                event,
                Reclaimed::AcceptRoute {
                    target,
                    cause: accept::Failure::Syscall(error),
                    flow: Flow::Last,
                } if target.route() == route && *error == Errno::INVALID_ARGUMENT
            )), "{reports:?}");
        }).expect("combined listener deadline");
    }
}
