use dope::{core::dope_sys::thread, runtime::process::STACK};
use dope_fiber::{
    session::Drive,
    task::{Fiber, time::budget},
};
use dope_test::harness::peer::{AcceptScript, TcpAcceptor};
pub mod common;

use std::{
    convert::Infallible,
    fmt::Debug,
    net::{SocketAddr, TcpListener},
    time::Duration,
};

use common::client::{
    Shutdown,
    config::FLAVORS,
    retry::{AGGRESSIVE, Post},
    runtime::{
        cases::{Flavor, Request},
        origins, peer, pools,
    },
};
use dope::manifold::client::attempt;
use dope::manifold::network::conn::event;
use sark::client::protocol::retry::Policy;
use sark_client::{
    Client, Error, Failure, RequestError, Safety,
    config::Config,
    conn,
    conn::connect,
    exchange::{capacity, timeout},
    process::{self, Process as _},
    protocol::{self, response},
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

fn assert_invalid_head<'app, 'd: 'app, C: Client<'app, 'd>>(app: &mut impl Drive<'d>, client: C)
where
    C::Error: Debug,
    for<'a> &'a mut C::Stream: Fiber<'d, Output = Option<Result<response::Event<'d>, Failure>>>,
{
    let mut response = app
        .drive((), client.stream(Method::POST, "/effect", b"effect"))
        .expect("stream driver")
        .expect("response stream");
    let result = loop {
        match app.drive((), &mut response) {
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

fn assert_refused<E, M>(failure: &Failure<E, M>, expected: u8) {
    assert_eq!(failure.attempt(), expected);
    assert_eq!(failure.safety(), Safety::PossiblyCommitted);
    assert!(matches!(failure.cause(), Error::Connect(
        connect::Error::Attempt(attempt::ConnectFault::Transport(
            event::ConnectError::Connect(errno)
        ))
    ) if errno.is_refused()));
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
            peer::Conn::shutdown(&accepted)?;
            Ok(())
        },
        |server| {
            let config = Config::new(server.addr().to_string()).timeout(Duration::from_secs(3));
            let mut server = Some(server);
            origins::Plan::new(config, 1, 1, 1)
                .expect("reconnect plan")
                .enter(
                    (),
                    |app| {
                        let handle = app.handle;
                        let mut observed = 0;
                        let result = app
                            .app
                            .drive(
                                (),
                                handle.observed(
                                    Method::GET,
                                    "/retry",
                                    &[],
                                    &[],
                                    |failure| {
                                        observed += 1;
                                        if let Some(server) = server.take() {
                                            assert_eq!(failure.attempt(), observed);
                                            assert_eq!(failure.safety(), Safety::PossiblyCommitted);
                                            assert!(matches!(
                                                failure.cause(),
                                                Error::Transport(conn::Error::Classified(
                                                    conn::Kind::RemoteEof
                                                ))
                                            ));
                                            server
                                                .finish()
                                                .expect("peer thread")
                                                .expect("first GET");
                                        } else {
                                            assert_refused(failure, observed);
                                        }
                                    },
                                    |_, _, _| Ok::<_, process::Error<Infallible>>(()),
                                ),
                            )
                            .expect("drive reconnect");
                        assert_eq!(observed, 2);
                        assert_refused(&result.err().expect("closed listener"), 3);
                    },
                    &mut Shutdown,
                )
                .expect("HTTP client execution");
        },
    )
    .expect("spawn committed peer");
}

#[test]
fn post_is_not_replayed() {
    let large = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nlarge";
    for flavor in FLAVORS {
        for (policy, post) in [
            (Policy::default(), Post::Disconnect),
            (AGGRESSIVE, Post::Disconnect),
            (AGGRESSIVE, Post::Timeout),
            (AGGRESSIVE, Post::Reply(large)),
        ] {
            let mut acceptor =
                TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("peer listener");
            let address = acceptor.local_addr().expect("peer address");
            let (served, ()) = thread::Join::scope(
                move || {
                    let config = Config::new(address.to_string()).retry(policy);
                    let long = Duration::from_secs(3);
                    let config = match post {
                        Post::Timeout => config.timeout(Duration::from_millis(50)),
                        Post::Reply(_) => config.wire_limit(4).timeout(long),
                        Post::Disconnect => config.timeout(long),
                    };
                    effect(flavor, address, config)
                        .run(|result| {
                            let failure = result.err().expect("committed POST must fail");
                            assert_eq!(failure.safety(), Safety::PossiblyCommitted);
                            assert!(match post {
                                Post::Disconnect => matches!(failure.cause(),
                                    Error::Transport(error) if error.kind() == conn::Kind::RemoteEof),
                                Post::Timeout => matches!(failure.cause(), Error::Timeout(error)
                                    if error.phase() == timeout::Phase::Head
                                        && error.elapsed() == budget::Elapsed::Budget),
                                Post::Reply(_) => matches!(failure.cause(),
                                    Error::Protocol(protocol::Error::BodyLimit)),
                            });
                        })
                        .expect("drive request fixture");
                },
                STACK,
                |join| (post.serve(&mut acceptor), join.finish()),
            )
            .expect("client worker");
            served.expect("peer exchange");
            peer::Conn::empty(&mut acceptor).expect("no replayed requests");
        }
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
                                app.wait().expect("fixed stream failure readiness");
                                assert_invalid_head(app.app, app.handle);
                            },
                            &mut Shutdown,
                        ),
                    Flavor::OnDemand => origins::Plan::new(config, 1, 1, 1)
                        .expect("on-demand stream failure topology")
                        .enter(
                            (),
                            |app| assert_invalid_head(app.app, app.handle),
                            &mut Shutdown,
                        ),
                }
                .expect("HTTP client execution");
            },
            STACK,
            |join| {
                let result =
                    Post::Reply(b"HTTP/1.1 200 OK\r\nBad Name: value\r\nContent-Length: 0\r\n\r\n")
                        .serve(&mut acceptor);
                (result, join.finish())
            },
        )
        .expect("client worker");
        served.expect("peer exchange");
        peer::Conn::empty(&mut acceptor).expect("no replayed requests");
    }
}

#[test]
fn redirect_failure_commits() {
    for flavor in FLAVORS {
        for local in [false, true] {
            let mut acceptor =
                TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("peer listener");
            let address = acceptor.local_addr().expect("peer address");
            let target = if local {
                format!("/{}", "x".repeat(128))
            } else {
                let listener =
                    TcpListener::bind("127.0.0.1:0").expect("unavailable redirect target");
                let addr = listener.local_addr().expect("redirect target address");
                format!("http://{addr}/next")
            };
            let response = format!(
                "HTTP/1.1 307 Temporary Redirect\r\nLocation: {target}\r\nContent-Length: 0\r\n\r\n"
            );
            let (served, ()) = thread::Join::scope(
                move || {
                    let config = Config::new(address.to_string())
                        .request_pool(2, 128)
                        .retry(AGGRESSIVE)
                        .timeout(Duration::from_millis(200));
                    effect(flavor, address, config)
                        .run(|result| {
                            let failure = result.err().expect("redirect follow must fail");
                            assert_eq!(failure.attempt(), 1);
                            assert_eq!(failure.safety(), Safety::PossiblyCommitted);
                            if local {
                                assert!(matches!(
                                    failure.cause(),
                                    Error::Capacity(capacity::Error::RequestBytes(gap))
                                        if gap.into_parts().1 == 128
                                ));
                            } else {
                                assert!(matches!(
                                    failure.cause(),
                                    Error::Request(RequestError::CrossOrigin)
                                ));
                            }
                        })
                        .expect("drive request fixture");
                },
                STACK,
                |join| {
                    (
                        Post::Reply(response.as_bytes()).serve(&mut acceptor),
                        join.finish(),
                    )
                },
            )
            .expect("client worker");
            served.expect("peer exchange");
            peer::Conn::empty(&mut acceptor).expect("no replayed requests");
        }
    }
}

#[test]
fn redirect_retry_boundary() {
    use dope_test::harness::GUARD;

    for (status, attempts) in [(303, 3), (307, 1)] {
        let acceptor = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("redirect listener");
        let address = acceptor.local_addr().expect("redirect address");
        thread::Join::scope(
            move || {
                let config = Config::new(address.to_string()).timeout(Duration::from_secs(3));
                effect(Flavor::OnDemand, address, config)
                    .run(|result| {
                        assert_refused(&result.err().expect("closed redirect target"), attempts);
                    })
                    .expect("drive redirect");
            },
            STACK,
            |join| {
                let first = acceptor.accept_in(Some(GUARD)).expect("initial connection");
                drop(acceptor);
                first.read_wait(Some(GUARD)).expect("read deadline");
                let mut conn = peer::Conn::new(&first);
                let request = conn.try_request().expect("initial request").expect("POST");
                assert!(request.is_effect());
                let reply = format!(
                    "HTTP/1.1 {status} Redirect\r\nLocation: /next\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
                );
                conn.write_all(reply.as_bytes()).expect("redirect reply");
                conn.closed().expect("no replay on initial connection");
                join.finish()
            },
        )
        .expect("client worker");
    }
}
