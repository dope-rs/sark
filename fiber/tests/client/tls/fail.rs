use std::{
    io::ErrorKind,
    net::SocketAddr,
    time::{Duration, Instant},
};

use crate::common::{
    Yield,
    client::{
        Shutdown,
        runtime::{
            server::{RETAINED_PATHS, Server},
            tls::{Build, Plan},
        },
    },
};
use dope::{core::dope_sys::thread, manifold::network::wire::terminal, runtime::process};
use dope_fiber::session::Drive;
use dope_test::harness::GUARD;
use dope_tls::{rustls::ClientConnection, tls::Tls};
use sark_client::{
    Client as _, Error, Failure, Ready, Request as _, Safety, config,
    conn::{self, Cause, Kind},
    exchange::capacity,
    protocol::response,
};
use sark_core::http::method::Method;

fn assert_truncated(failure: &Failure<Cause<'_, terminal::Error<'_, Tls<ClientConnection>>>>) {
    assert_eq!(failure.safety(), Safety::PossiblyCommitted);
    let Error::Transport(error) = failure.cause() else {
        unreachable!("transport")
    };
    assert_eq!(error.kind(), Kind::Wire);
    let (conn::Error::Wire { detail, .. }
    | conn::Error::Transmit {
        wire: Some(detail), ..
    }) = error
    else {
        unreachable!("wire")
    };
    assert!(matches!(detail.causes(),
        (dope_tls::Error::Io(error), None) if error.kind() == ErrorKind::UnexpectedEof));
}

fn assert_live<'d>(app: &mut impl Drive<'d>, client: &impl Ready<'d>, count: usize) {
    let start = Instant::now();
    while client.connections() != count {
        assert!(start.elapsed() < GUARD, "expected {count} TLS connections");
        app.drive((), Yield::new()).expect("drive readiness");
    }
}

#[test]
fn recycles_failures() {
    const PATHS: [&str; 3] = ["/retain-first", "/retain-second", "/after-release"];

    let (server, addr) = Server::bind().expect("bind TLS server");
    let serve = move || server.try_truncate(&PATHS);
    thread::Join::scope(serve, process::STACK, |join| {
        let plan = Plan::new(
            addr,
            config::Config::try_new("test.local")
                .expect("HTTP host allocation")
                .timeout(Duration::from_secs(2)),
            4,
            4,
            1,
        )
        .expect("TLS client plan");
        plan.enter(
            |mut app| {
                let client = app.handle;
                let second = {
                    let [first, second] = [PATHS[0], PATHS[1]].map(|path| {
                        app.wait().expect("TLS connection");
                        app.app
                            .drive((), client.send_with(Method::POST, path, &[], &[]))
                            .expect("truncation driver")
                            .err()
                            .expect("truncated request")
                    });
                    app.wait().expect("third TLS connection");
                    let denied = app
                        .app
                        .drive(
                            (),
                            client.send_with(Method::POST, "/must-not-submit", &[], &[]),
                        )
                        .expect("drive exhausted report capacity")
                        .err()
                        .expect("report capacity rejection");
                    assert_eq!(denied.safety(), Safety::BeforeSubmit);
                    assert!(matches!(
                        denied.cause(),
                        Error::Capacity(capacity::Error::FailureReport)
                    ));
                    assert_truncated(&first);
                    second
                };
                let recycled = app
                    .app
                    .drive((), client.send_with(Method::POST, PATHS[2], &[], &[]))
                    .expect("drive after report release")
                    .err()
                    .expect("truncated after release");
                assert_truncated(&second);
                assert_truncated(&recycled);
            },
            &mut Shutdown,
        )
        .expect("run retained-failure client");
        join.finish()
    })
    .expect("raw TLS server thread")
    .expect("TLS server execution");
}

#[test]
fn skips_blocked_report() {
    let (server, addr) = Server::bind().expect("bind TLS server");
    let serve = move || server.try_retained();
    thread::Join::scope(serve, process::STACK, |join| {
        let plan = Plan::new(
            addr,
            config::Config::try_new("test.local")
                .expect("HTTP host allocation")
                .timeout(Duration::from_secs(2))
                .inflight(3)
                .failures(0),
            4,
            8,
            2,
        )
        .expect("TLS client plan");
        plan.enter(
            |app| {
                let client = app.handle;
                let [first, failed, second, third, finish] = RETAINED_PATHS;
                assert_live(app.app, &client, 2);
                let retained = app
                    .app
                    .drive((), client.send_with(Method::POST, failed, &[], &[]))
                    .expect("failure driver")
                    .err()
                    .expect("retained TLS failure");
                assert!(matches!(retained.cause(), Error::Transport(_)));
                assert_live(app.app, &client, 1);
                let first = app
                    .app
                    .drive((), client.stream_get(first))
                    .expect("first admission driver")
                    .ok()
                    .expect("first stream");
                assert_live(app.app, &client, 2);
                let [second, third] = [second, third].map(|path| {
                    app.app
                        .drive((), client.stream_get(path))
                        .expect("admission driver")
                        .ok()
                        .expect("skip blocked lane")
                });
                for mut stream in [first, second, third] {
                    let mut status = None;
                    while let Some(event) = app.app.drive((), &mut stream).expect("response driver")
                    {
                        if let response::Event::Head(head) =
                            event.ok().expect("response on armed lane")
                        {
                            status = Some(head.status().as_u16());
                        }
                    }
                    assert_eq!(status, Some(200));
                }
                app.app
                    .drive((), client.get(finish))
                    .expect("final request driver")
                    .ok()
                    .expect("released report reused");
            },
            &mut Shutdown,
        )
        .expect("TLS client execution");
        join.finish()
    })
    .expect("TLS server thread")
    .expect("TLS server execution");
}

#[test]
fn rejects_report_overflow() {
    let error = Plan::new(
        SocketAddr::from(([127, 0, 0, 1], 1)),
        config::Config::try_new("test.local")
            .expect("HTTP host allocation")
            .failures(usize::MAX),
        1,
        1,
        1,
    );
    assert!(matches!(
        &error,
        Err(Build::Config(config::Error::FailureReports {
            live: 1,
            retained: usize::MAX,
        }))
    ));
}
