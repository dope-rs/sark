use common::client::runtime::{cases::Flavor, origins, peer, peer::Conn, pools};
use dope::core::executor::drive;
use dope_fiber::session::Drive as _;
use dope_test::harness::peer::AcceptScript;
pub mod common;

use std::{assert_matches, time::Duration};

use common::client::response::Pending;
use common::client::{Sockets, config::FLAVORS, retry::AGGRESSIVE, runtime::cases::Request};
use dope_fiber::reply::usage::{Capacity, Resource};
use dope_fiber::task::time::budget::Elapsed;
use o3::buffer::{hold, raw::Chunks as _, storage::provided::account};
use sark_client::config::{Config, Stage};
use sark_client::{Error, Failure, Safety, exchange::capacity, exchange::timeout, protocol};
use sark_http::method::Method;

#[test]
fn response_at_cap_succeeds() -> Result<(), peer::Run> {
    let body = b"Hello, World!";
    peer::Reply::body("", body, |addr| {
        for flavor in FLAVORS {
            let config = Config::new(addr.to_string()).wire_limit(body.len());
            Request::get(flavor, addr, config, "/")
                .run(|result| {
                    let response = result.expect("HTTP response");
                    assert_eq!(response.status().as_u16(), 200);
                    assert!(response.chunks().flatten().eq(body));
                })
                .expect("drive request fixture");
        }
    })
}

#[test]
fn response_limits() -> Result<(), peer::Run> {
    enum Limit {
        Wire,
        Delivery,
        Ingress,
    }

    peer::Reply::body("", &[b'x'; 4096], |addr| {
        for flavor in FLAVORS {
            for limit in [Limit::Wire, Limit::Delivery, Limit::Ingress] {
                let config = Config::new(addr.to_string());
                let config = match limit {
                    Limit::Wire => config.wire_limit(1024),
                    Limit::Delivery => config.wire_limit(4096).queue_bytes(64),
                    Limit::Ingress => config.wire_limit(4096).wire_memory(256).queue_bytes(8192),
                };
                Request::get(flavor, addr, config, "/")
                    .run(|outcome| {
                        let error = outcome.err().expect("oversized response");
                        assert_eq!(error.safety(), Safety::PossiblyCommitted);
                        let cause = error.cause();
                        match limit {
                            Limit::Wire => {
                                assert_matches!(cause, Error::Protocol(protocol::Error::BodyLimit))
                            }
                            Limit::Delivery => assert_matches!(
                                cause,
                                Error::Capacity(capacity::Error::ResponseCapacity(
                                    Capacity::Limit {
                                        resource: Resource::Bytes,
                                        limit: 64,
                                        ..
                                    }
                                ))
                            ),
                            Limit::Ingress => assert_matches!(cause,
                                Error::Protocol(protocol::Error::Retention(hold::Error::Account(
                                    account::Cause::Budget(budget)
                                ))) if {
                                    let (need, spare) = budget.into_parts();
                                    need.get() > 256 && spare <= 256
                                }
                            ),
                        }
                    })
                    .expect("drive request fixture");
            }
        }
    })
}

#[test]
fn staging_ceiling_closes() {
    const HEAD_LIMIT: usize = 16 * 1024;

    for flavor in FLAVORS {
        AcceptScript::with(
            move |acceptor| {
                use common::client::runtime::peer::Error;
                use dope_test::harness::peer::Error::Syscall;
                let conn_io = acceptor.accept().map_err(Error::Io)?;
                let mut conn = Conn::new(&conn_io);
                conn.try_request()?.expect("client request");

                let mut prefix = b"HTTP/1.1 200 OK\r\nX-Fill: ".to_vec();
                prefix.resize(HEAD_LIMIT, b'x');
                conn.write_all(&prefix).map_err(Error::Io)?;
                match conn.closed() {
                    Err(Error::Io(Syscall(error)))
                        if error.is_aborted() || error.is_reset() =>
                    {
                        Ok(())
                    }
                    result => result,
                }
            },
            |server| {
                let config = Config::new(server.addr().to_string())
                    .head_limit(HEAD_LIMIT)
                    .wire_memory(HEAD_LIMIT * 2)
                    .queue_bytes(HEAD_LIMIT * 2);
                let mut checked = false;
                match flavor {
                    Flavor::Fixed => pools::Plan::new(server.addr(), config, 1, 1)
                        .expect("fixed client plan")
                        .enter(
                            server.completion(),
                            |mut app| {
                                app.wait().expect("active endpoint");
                                let client = app.handle;
                                let checked = &mut checked;
                                let result = app.app.drive((),dope_fiber::fiber!('_ => async move {
                                    let response = sark_client::Request::send_with(
                                        &client, Method::GET, "/", &[], &[],
                                    ).await;
                                    Pending::staging(response.map_err(Failure::widen), checked).await;
                                }));
                                assert_matches!(result, Err(drive::Error::Shutdown));

                            },
                            &mut Sockets,
                        ),
                    Flavor::OnDemand => origins::Plan::new(config, 1, 1, 1)
                        .expect("on-demand client plan")
                        .enter(
                            server.completion(),
                            |app| {
                                let client = app.handle;
                                let checked = &mut checked;
                                let result = app.app.drive((),dope_fiber::fiber!('_ => async move {
                                    let response = sark_client::Request::send_with(
                                        &client, Method::GET, "/", &[], &[],
                                    ).await;
                                    Pending::staging(response, checked).await;
                                }));
                                assert_matches!(result, Err(drive::Error::Shutdown));

                            },
                            &mut Sockets,
                        ),
                }.expect("HTTP client execution");
                assert!(checked, "the exact staging failure was observed");
                server
                    .finish()
                    .expect("peer thread")
                    .expect("the exact staging ceiling must close the client connection");
            },
        )
        .expect("spawn staging-capacity peer");
    }
}

#[test]
fn timeout_retry() {
    let short = Duration::from_millis(50);
    let long = Duration::from_secs(3);
    for flavor in FLAVORS {
        for (method, wire, total, head, elapsed) in [
            (Method::GET, "GET", long, short, None),
            (Method::GET, "GET", short, long, Some(Elapsed::Budget)),
            (Method::POST, "POST", long, short, Some(Elapsed::Limit)),
        ] {
            AcceptScript::with(
                move |acceptor| {
                    let accepted = acceptor.accept()?;
                    let mut first = peer::Conn::new(&accepted);
                    assert_eq!(first.try_request()?.expect("first request").method(), wire);
                    first.closed()?;
                    if elapsed.is_none() {
                        let accepted = acceptor.accept()?;
                        let mut second = peer::Conn::new(&accepted);
                        assert_eq!(second.try_request()?.expect("retried get").method(), "GET");
                        second.write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                        )?;
                        second.closed()?;
                    }
                    peer::Conn::empty(acceptor)
                },
                |server| {
                    let addr = server.addr();
                    let config = Config::new(addr.to_string())
                        .retry(AGGRESSIVE)
                        .timeout(total)
                        .limit(Stage::Head, head);
                    Request::new(flavor, addr, config, method, "/", &[], &[])
                        .run(|outcome| {
                            if let Some(elapsed) = elapsed {
                                let failure = outcome.err().expect("terminal timeout");
                                assert!(matches!(failure.cause(), Error::Timeout(error)
                                    if error.phase() == timeout::Phase::Head
                                        && error.elapsed() == elapsed));
                                assert_eq!(failure.attempt(), 1);
                                assert_eq!(failure.safety(), Safety::PossiblyCommitted);
                            } else {
                                assert_eq!(outcome.expect("retry").status().as_u16(), 200);
                            }
                        })
                        .expect("drive request fixture");
                    server
                        .finish()
                        .expect("peer thread")
                        .expect("response peer");
                },
            )
            .expect("response peer");
        }
    }
}
