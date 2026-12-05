use dope::core::{
    dope_sys::{io::reactor::event::Report, table::token::host},
    driver::{retained::flight::Arena, route::KeyTag},
    executor::{self, session, task::time::budget},
    platform::thread,
};
use dope::runtime::process::STACK;
use dope_test::harness::peer::{AcceptScript, TcpAcceptor};
pub mod common;

use std::{
    convert::Infallible,
    net::{SocketAddr, TcpListener},
    time::Duration,
};

use common::client::{
    Shutdown,
    config::FLAVORS,
    retry::{AGGRESSIVE, Post},
    runtime::{
        cases::{Flavor, request::Request},
        origins, peer, pools,
    },
};
use dope::manifold::client::attempt;
use dope::manifold::network::conn::event;
use sark::client::protocol::retry::Policy;
use sark_client::{Error, Failure, RequestError, Safety, Stream, conn, connect, protocol, timeout};
use sark_client::{
    config::{Config, report},
    process::{self, Process as _},
};
use sark_http::{
    h1::{field::syntax, head},
    method::Method,
};

fn effect<'a>(flavor: Flavor, address: SocketAddr, config: Config) -> Request<'a> {
    Request::new(
        flavor,
        address,
        config,
        Method::POST,
        "/effect",
        &[],
        b"effect",
    )
}

fn assert_timeout<T, E, M>(result: Result<T, Failure<E, M>>) {
    assert!(
        matches!(result, Err(failure)
        if failure.safety() == Safety::PossiblyCommitted
            && matches!(failure.cause(), Error::Timeout(error)
                if error.phase() == timeout::Phase::Head
                    && error.elapsed() == budget::Elapsed::Budget)),
        "POST must time out after commitment"
    );
}

fn assert_invalid_head<'d, B: ?Sized, E>(
    app: &mut session::App<
        '_,
        '_,
        'd,
        impl executor::raw::App<'d>,
        impl Report<Event = <Arena as host::raw::Drain>::Reported>,
        impl executor::Startup,
    >,
    mut response: Stream<'_, 'd, B, KeyTag<0>, E>,
) where
    report::Never: report::raw::Policy<E>,
{
    let result = loop {
        match app.drive(&mut response) {
            Ok(Some(Ok(_))) => {}
            result => break result,
        }
    };
    assert!(
        matches!(
            &result, Ok(Some(Err(failure)))
            if failure.safety() == Safety::PossiblyCommitted
                && matches!(failure.cause(),
                    Error::Protocol(protocol::Error::Head(head::ParseError::Field(
                        syntax::Error::Name { offset: 20, actual: b' ' }
                    ))))
        ),
        "invalid field must fail before completion; driver error: {:?}",
        result.as_ref().err()
    );
}

#[test]
fn retains_commitment() {
    AcceptScript::with(
        |acceptor| -> Result<(), peer::Error> {
            let accepted = acceptor.accept()?;
            let mut conn = peer::Conn::new(&accepted);
            let request = conn.try_request()?.expect("committed request");
            assert_eq!(request.method(), "GET");
            assert_eq!(request.target(), "/retry");
            peer::try_shutdown(&accepted)?;
            Ok(())
        },
        |server| {
            let config = Config::new(server.addr().to_string()).timeout(Duration::from_secs(3));
            let mut server = Some(server);
            origins::Plan::new(config, 1, 1, 1)
                .expect("reconnect plan")
                .enter((),
|app| Ok::<_, Infallible>({
                        let handle = app.handle;
                        let mut observed = 0;
                        let failure = app
                            .app
                            .drive(handle.process_observed(
                                Method::GET,
                                "/retry",
                                &[],
                                &[],
                                |failure| {
                                    observed += 1;
                                    assert_eq!(failure.attempt(), observed);
                                    assert_eq!(failure.safety(), Safety::PossiblyCommitted);
                                    if let Some(server) = server.take() {
                                        assert!(matches!(
                                            failure.cause(),
                                            Error::Transport(conn::Error::Classified(
                                                conn::Kind::RemoteEof
                                            ))
                                        ));
                                        server.finish().expect("peer thread").expect("first GET");
                                    } else {
                                        assert!(matches!(failure.cause(), Error::Connect(
                                            connect::Error::Attempt(attempt::ConnectFault::Transport(
                                                event::ConnectError::Connect(errno)
                                            ))
                                        ) if errno.is_refused()));
                                    }
                                },
                                |_, _, _| Ok::<_, process::Error<Infallible>>(()),
                            ))
                            .expect("drive reconnect")
                            .err()
                            .expect("closed listener");
                        assert_eq!(observed, 2);
                        assert_eq!(failure.attempt(), 3);
                        assert_eq!(failure.safety(), Safety::PossiblyCommitted);
                        assert!(matches!(failure.cause(), Error::Connect(
                            connect::Error::Attempt(attempt::ConnectFault::Transport(
                                event::ConnectError::Connect(errno)
                            ))
                        ) if errno.is_refused()));
                    }),
&mut Shutdown,
).unwrap_or_else(|cause| panic!("{}: {:?}", "client shutdown", cause.cause()));
        },
    )
    .expect("spawn committed peer");
}

#[test]
fn post_is_not_replayed() {
    for flavor in FLAVORS {
        for policy in [Policy::default(), AGGRESSIVE] {
            let mut acceptor =
                TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("peer listener");
            let address = acceptor.local_addr().expect("peer address");
            let (served, ()) = thread::Join::scope(
                move || {
                    let config = Config::new(address.to_string())
                        .retry(policy)
                        .timeout(Duration::from_secs(3));
                    effect(flavor, address, config)
                        .try_run(|result| {
                            let failure = result.err().expect("a response-free close must fail");
                            assert!(failure.safety() == Safety::PossiblyCommitted);
                            assert!(matches!(failure.cause(),
                            Error::Transport(error) if error.kind() == conn::Kind::RemoteEof));
                        })
                        .unwrap_or_else(|cause| {
                            panic!("{}: {:?}", "HTTP request execution", cause.cause())
                        });
                },
                STACK,
                |join| {
                    let result = (|| Post::Disconnect.serve(&mut acceptor))();
                    (result, join.finish())
                },
            )
            .expect("client worker");
            served.expect("peer exchange");
            peer::empty(&mut acceptor).expect("no replayed requests");
        }
    }
}

#[test]
fn scoped_timeouts_commit() {
    for flavor in FLAVORS {
        let mut acceptor = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("peer listener");
        let address = acceptor.local_addr().expect("peer address");
        let (served, ()) = thread::Join::scope(
            move || {
                let config = Config::new(address.to_string())
                    .retry(AGGRESSIVE)
                    .timeout(Duration::from_millis(50));
                effect(flavor, address, config)
                    .try_run(|result| assert_timeout(result))
                    .unwrap_or_else(|cause| {
                        panic!("{}: {:?}", "timed POST execution", cause.cause())
                    });
            },
            STACK,
            |join| {
                let result = (|| Post::Timeout.serve(&mut acceptor))();
                (result, join.finish())
            },
        )
        .expect("client worker");
        served.expect("peer exchange");
        peer::empty(&mut acceptor).expect("no replayed requests");
    }
}

#[test]
fn stream_failure_commits() {
    for flavor in FLAVORS {
        let mut acceptor = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("peer listener");
        let address = acceptor.local_addr().expect("peer address");
        let (served, ()) = thread::Join::scope(
            move || {
                let config = Config::new(address.to_string())
                    .retry(AGGRESSIVE)
                    .timeout(Duration::from_secs(3));
                match flavor {
                    Flavor::Fixed => pools::Plan::new(address, config, 1, 1)
                        .expect("fixed stream failure topology")
                        .enter(
                            (),
                            |mut app| {
                                Ok::<_, Infallible>({
                                    app.wait().expect("fixed stream failure readiness");
                                    let response = app
                                        .app
                                        .drive(app.handle.stream(
                                            Method::POST,
                                            "/effect",
                                            b"effect",
                                        ))
                                        .expect("fixed stream failure driver")
                                        .expect("fixed response stream");
                                    assert_invalid_head(app.app, response);
                                })
                            },
                            &mut Shutdown,
                        )
                        .unwrap_or_else(|cause| {
                            panic!("{}: {:?}", "fixed stream failure shutdown", cause.cause())
                        }),
                    Flavor::OnDemand => origins::Plan::new(config, 1, 1, 1)
                        .expect("on-demand stream failure topology")
                        .enter(
                            (),
                            |app| {
                                Ok::<_, Infallible>({
                                    let response = app
                                        .app
                                        .drive(app.handle.stream(
                                            Method::POST,
                                            "/effect",
                                            b"effect",
                                        ))
                                        .expect("on-demand stream failure driver")
                                        .expect("on-demand response stream");
                                    assert_invalid_head(app.app, response);
                                })
                            },
                            &mut Shutdown,
                        )
                        .unwrap_or_else(|cause| {
                            panic!(
                                "{}: {:?}",
                                "on-demand stream failure shutdown",
                                cause.cause()
                            )
                        }),
                }
            },
            STACK,
            |join| {
                let result = (|| {
                    Post::Reply(b"HTTP/1.1 200 OK\r\nBad Name: value\r\nContent-Length: 0\r\n\r\n")
                        .serve(&mut acceptor)
                })();
                (result, join.finish())
            },
        )
        .expect("client worker");
        served.expect("peer exchange");
        peer::empty(&mut acceptor).expect("no replayed requests");
    }
}

#[test]
fn redirect_failure_commits() {
    for flavor in FLAVORS {
        let target = {
            let listener = TcpListener::bind("127.0.0.1:0").expect("unavailable redirect target");
            listener.local_addr().expect("redirect target address")
        };
        let response = format!(
            "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{target}/next\r\nContent-Length: 0\r\n\r\n"
        );
        let mut acceptor = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("peer listener");
        let address = acceptor.local_addr().expect("peer address");
        let (served, ()) = thread::Join::scope(
            move || {
                let config = Config::new(address.to_string())
                    .retry(AGGRESSIVE)
                    .timeout(Duration::from_millis(200));
                effect(flavor, address, config)
                    .try_run(|result| {
                        let failure = result.err().expect("redirect follow must fail");
                        assert!(failure.safety() == Safety::PossiblyCommitted);
                        assert!(matches!(
                            failure.cause(),
                            Error::Request(RequestError::CrossOrigin)
                        ));
                    })
                    .unwrap_or_else(|cause| {
                        panic!("{}: {:?}", "HTTP request execution", cause.cause())
                    });
            },
            STACK,
            |join| {
                let result = (|| Post::Reply(response.as_bytes()).serve(&mut acceptor))();
                (result, join.finish())
            },
        )
        .expect("client worker");
        served.expect("peer exchange");
        peer::empty(&mut acceptor).expect("no replayed requests");
    }
}

#[test]
fn scoped_capacity_commits() {
    for flavor in FLAVORS {
        let mut acceptor = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("peer listener");
        let address = acceptor.local_addr().expect("peer address");
        let (served, ()) = thread::Join::scope(
            move || {
                let config = Config::new(address.to_string())
                    .retry(AGGRESSIVE)
                    .wire_limit(4)
                    .timeout(Duration::from_secs(3));
                effect(flavor, address, config)
                    .try_run(|result| {
                        let failure = result.err().expect("scoped request must fail");
                        assert!(failure.safety() == Safety::PossiblyCommitted);
                        assert!(matches!(
                            failure.cause(),
                            Error::Protocol(protocol::Error::BodyLimit)
                        ));
                    })
                    .unwrap_or_else(|cause| {
                        panic!("{}: {:?}", "scoped request execution", cause.cause())
                    });
            },
            STACK,
            |join| {
                let result = (|| {
                    Post::Reply(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nlarge",
                    )
                    .serve(&mut acceptor)
                })();
                (result, join.finish())
            },
        )
        .expect("client worker");
        served.expect("peer exchange");
        peer::empty(&mut acceptor).expect("no replayed requests");
    }
}
