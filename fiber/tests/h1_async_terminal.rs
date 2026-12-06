use dope::core::{
    Errno,
    dope_sys::io::reactor::{complete::flags::Flow, event::Reclaimed},
    driver::route::{KeyTag, Route, Tag},
    executor::{Build as _, session::Session},
    io::event::net::accept,
};
use dope_test::reclaim::Reports;
pub mod common;

use o3::base::Either;
use sark_fiber::server::Serve as _;
use std::{cell::Cell, convert::Infallible, time::Duration};

use common::{
    client,
    h1::terminal::{__W, App, CASES},
    server::{
        self, HTTP_LISTENER_ID, Plan,
        accept::{Listener as _, Listeners},
        peer::request_to_eof,
    },
};

const FAILURE: accept::Failure = accept::Failure::Syscall(Errno::INVALID_ARGUMENT);

fn assert_accept(reports: Reports<1>, route: Route) {
    std::assert_matches!(
        reports.into_events(),
        Ok(events) if !events.is_empty() && events.iter().all(|event| matches!(
            event,
            Reclaimed::AcceptRoute { target, cause, flow: Flow::Last }
                if target.route() == route && *cause == FAILURE
        ))
    );
}

#[test]
fn terminal_stops_pipeline() {
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| {
            let calls = Cell::new(0);
            let mut reports = Plan::try_reports(&plan).expect("retirement plan");
            let _done = App::serve(
                plan.with_bound(listener),
                context,
                __W(&calls),
                sark_fiber::Config::new(server::MAX_CONNECTIONS),
                &mut reports,
                crate::common::expect,
            );
            client::Shutdown
                .try_observe(reports)
                .expect("native reclamation");
            assert_eq!(
                calls.get(),
                1,
                "only the successful response resumes ingress"
            );
            Ok::<(), Infallible>(())
        },
        |address| {
            for (request, status, count) in CASES {
                let response = request_to_eof(address, request, Duration::from_secs(3))
                    .expect("closed pipeline response");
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
    use std::{net::SocketAddr, os::fd::AsFd as _};

    use dope::{
        core::{
            Backend,
            client::provider,
            dope_sys::io::{
                file::Dir,
                socket::{How, Socket as _},
            },
            io::socket::Listener,
            platform::thread,
        },
        manifold::network::listener::{AcceptError, ExecutionError},
        runtime::process::{self, control},
    };
    use dope_test::harness::{GUARD, scenario::process::Deadline};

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
        let serve = move || {
            worker.run(|context| {
                let calls = Cell::new(0);
                let mut reports = Plan::try_reports(&plan).expect("retirement plan");
                let matched = App::serve(
                    plan.with_bound(listener),
                    context,
                    __W(&calls),
                    sark_fiber::Config::new(server::MAX_CONNECTIONS),
                    &mut reports,
                    |_, result| {
                        matches!(result, Err(provider::Diagnostic {
                        cause: provider::Cause::Output(ExecutionError::Accept {
                            cause: AcceptError::Completion(cause),
                            drive: None,
                        }), ..
                    }) if *cause == FAILURE)
                    },
                );
                assert!(matched);
                assert_accept(reports, KeyTag::<HTTP_LISTENER_ID>::ROUTE);
                Ok::<(), Infallible>(())
            })
        };
        let served = thread::Join::scope(serve, process::STACK, |join| {
            main.wait_ready(GUARD).expect("installed server");
            Backend::shutdown::<Errno>(fault.as_fd(), How::READ).expect("stop native listener");
            main.wait_done(GUARD)
                .expect("finish before external shutdown");
            join.finish()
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
    use dope::core::driver::route::{FrameworkTag, kind};
    use dope::core::driver::settings::claim::Needs;
    use dope::core::executor::task::{PollFn, Race};

    use dope::core::Backend;
    use dope::core::io::socket::Listener;
    use dope::manifold::network::listener::config::Prepared;
    use dope::manifold::network::listener::{AcceptError, Domain, Watch};
    use dope::manifold::network::wire;
    use dope::manifold::timing::interval::Interval;
    use dope::runtime::random::HashState;
    use dope_test::harness::{GUARD, scenario::process::Deadline};
    use o3::base::cell::region::Token;
    use sark_core::life::mode::Disabled;
    use sark_h1::server::{date, run::Root};
    use sark_h2::server::runtime;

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
                    let expected = AcceptError::Completion(FAILURE);
                    Token::scope(|h1_brand| {
                        Token::scope(|h2_brand| {
                            let driver = session.driver();
                            let (install, deadline) = first.into_install(wire::Identity);
                            let hash = HashState::new(driver, Domain::for_listener(0));
                            let prepared = install.prepare(hash, driver).expect("H1 storage");
                            let h1_app = App::try_new::<wire::Identity, KeyTag<0>, _, _>(
                                h1_brand,
                                &state,
                                sark_fiber::Config::new(server::MAX_CONNECTIONS),
                                Disabled,
                                prepared.binding(driver.driver_ref()),
                                deadline,
                                &clock,
                            )
                            .expect("H1 application");
                            let (h1_sink, mut h1_wait) = h1_watch.split();
                            let native = prepared
                                .build(h1_app, h1_sink, driver)
                                .expect("H1 listener");
                            let date =
                                Interval::<KeyTag<1>>::every_second(driver).expect("Date interval");
                            let first = Root::new(native, &clock, date);
                            let hash = HashState::new(driver, Domain::for_listener(2));
                            let (pending, prepared) = second
                                .tasks(1)
                                .prepare_in(wire::Identity, hash, driver)
                                .expect("H2 storage");

                            let h2_app = App::try_h2(
                                h2_brand,
                                &state,
                                sark_fiber::Config::new(1),
                                pending,
                                prepared.binding(driver.driver_ref()),
                            )
                            .expect("H2 application");
                            let (h2_sink, mut h2_wait) = h2_watch.split();
                            let second = prepared
                                .build(h2_app, h2_sink, driver)
                                .expect("H2 listener");
                            let h1_wait = PollFn::new(move |cx| h1_wait.poll(cx.completion()));
                            let h2_wait = PollFn::new(move |cx| {
                                let result = h2_wait.poll(cx.completion());
                                if let Some(fault) = fault.take() {
                                    Backend::shutdown::<Errno>(fault.as_fd(), How::READ)
                                        .expect("stop selected listener");
                                }
                                result
                            });
                            let done =
                                Session::run(session, Listeners::new(first, second), |app| {
                                    app.drive_until(Race::new(h1_wait, h2_wait))
                                });
                            let result = done
                                .as_ref()
                                .map_err(|error| error.cause())
                                .expect("combined session retirement");
                            let observed = match result.as_ref().expect("drive") {
                                ControlFlow::Break(Either::Left(cause)) => Some((0, *cause)),
                                ControlFlow::Break(Either::Right(cause)) => Some((1, *cause)),
                                ControlFlow::Continue(_) => None,
                            };
                            assert_eq!(observed, Some((selected, expected)));
                        })
                    });
                    let watches = [&h1_watch, &h2_watch];
                    assert_eq!(watches[selected].error(), Some(expected));
                    assert!(watches[1 - selected].error().is_none());
                },
                |native| native.expect("combined driver"),
            );
            let route = [<KeyTag<0> as Tag>::ROUTE, <KeyTag<2> as Tag>::ROUTE][selected];
            assert_accept(reports, route);
        })
        .expect("combined listener deadline");
    }
}
