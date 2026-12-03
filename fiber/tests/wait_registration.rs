use common::client::Shutdown;
use std::convert::Infallible;
pub mod common;

use std::{cell::Cell, net::TcpListener, task::Poll, time::Duration};

use common::client::runtime::{
    calls::{Cancel, Reconnect, WAIT_PATHS, WAIT_RESPONSE},
    origins, peer, pools,
};
use dope::core::executor::task::{Join, PollFn, batch, context::wake::Waker, race::Race};
use dope_test::harness::peer::{AcceptScript, TcpAcceptor};
use o3::base::Either;
use sark_client::protocol::response;
use sark_client::{Ready as _, config::Config};

#[test]
fn rearms_after_failure() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("reserve peer address");
    let address = listener.local_addr().expect("peer address");
    drop(listener);
    pools::Plan::new(
        address,
        Config::try_new("127.0.0.1").expect("HTTP host allocation"),
        1,
        1,
    )
    .expect("client plan")
    .enter(
        (),
        |mut scope| {
            Ok::<_, Infallible>({
                let client = scope.handle;
                let deadline = client.sleep(Duration::from_secs(3)).expect("wait deadline");
                let wait = Reconnect::new(client.wait_active(), address);
                assert!(matches!(
                    scope.app.drive(Race::new(deadline, wait)),
                    Ok(Either::Right(Ok(Ok(()))))
                ));
            })
        },
        &mut Shutdown,
    )
    .unwrap_or_else(|cause| panic!("{}: {:?}", "client shutdown", cause.cause()));
}

#[test]
fn rearms_reserved() {
    AcceptScript::with(
        |acceptor| -> Result<(), peer::Error> {
            let stream = acceptor.accept()?;
            let mut conn = peer::Conn::new(&stream);
            for path in WAIT_PATHS {
                let request = conn.try_request()?.expect("queued client request");
                assert_eq!(request.target(), path);
                conn.write_all(WAIT_RESPONSE)?;
            }
            Ok(())
        },
        |server| {
            origins::Plan::new(Config::new(server.addr().to_string()).inflight(1), 1, 4, 1)
                .expect("client plan")
                .enter(
                    (),
                    |mut scope| {
                        Ok::<_, Infallible>({
                            let client = scope.handle;
                            let deadline = client
                                .sleep(Duration::from_secs(3))
                                .expect("admission deadline");
                            let requests = dope_fiber::fiber!('_ => async move {
                                let mut pool = batch::Pool::<2>::acquire()
                                    .await
                                    .expect("request task pool");
                                batch::Join::from_fn(&mut pool, |index| {
                                    client.get(WAIT_PATHS[index.get()])
                                }).await
                            });
                            let result = scope
                                .app
                                .drive(Race::new(deadline, requests))
                                .expect("drive request tasks");
                            let Either::Right(replies) = result else {
                                panic!("admission wake lost");
                            };
                            for result in replies.expect("join request tasks") {
                                result.expect("queued client response");
                            }
                        })
                    },
                    &mut Shutdown,
                )
                .unwrap_or_else(|cause| panic!("{}: {:?}", "client shutdown", cause.cause()));
            server
                .finish()
                .expect("peer thread")
                .expect("queued peer requests");
        },
    )
    .expect("start peer");
}

#[test]
fn ready_survives_cancel() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("reserve peer address");
    let address = listener.local_addr().expect("peer address");
    drop(listener);
    pools::Plan::new(
        address,
        Config::try_new("127.0.0.1")
            .expect("HTTP host allocation")
            .idle_timeout(Duration::ZERO),
        1,
        4,
    )
    .expect("client plan")
    .enter((),
|mut scope| Ok::<_, Infallible>({
            let client = scope.handle;
            let deadline = client.sleep(Duration::from_secs(3)).expect("wait deadline");
            let waits = dope_fiber::fiber!('_ => async move {
                let waiting = Cell::new(0);
                let canceled = Cell::new(false);
                let listener = Cell::new(None);
                let mut pool = batch::Pool::<2>::acquire().await.expect("wait task pool");
                batch::Join::from_fn(&mut pool, |_| {
                    Cancel::new(
                        client.wait_active(),
                        || client.connections() != 0 && !canceled.replace(true),
                        || {
                            let count = waiting.get() + 1;
                            waiting.set(count);
                            if count == 2 {
                                listener.set(Some(TcpListener::bind(address).expect("start peer")));
                            }
                        },
                    )
                }).await
            });
            let result = scope
                .app
                .drive(Race::new(deadline, waits))
                .expect("drive wait tasks");
            let Either::Right(replies) = result else {
                panic!("readiness wake lost");
            };
            let mut ready = replies.expect("join wait tasks").flatten();
            ready
                .next()
                .expect("surviving waiter")
                .expect("connection ready");
            assert!(ready.next().is_none(), "one notified waiter canceled");
        }),
&mut Shutdown,
).unwrap_or_else(|cause| panic!("{}: {:?}", "client shutdown", cause.cause()));
}

#[test]
fn dispatch_survives_cancel() {
    use dope_test::{fibers::Yield, harness::peer::Error};

    let reserved = TcpListener::bind("127.0.0.1:0").expect("reserve peer address");
    let address = reserved.local_addr().expect("peer address");
    drop(reserved);
    pools::Plan::new(
        address,
        Config::try_new("127.0.0.1").expect("HTTP host allocation").idle_timeout(Duration::ZERO),
        1,
        4,
    )
    .expect("client plan")
    .enter((),
|mut scope| Ok::<_, Infallible>({
            let client = scope.handle;
            let deadline = client.sleep(Duration::from_secs(3)).expect("request deadline");
            let listener = Cell::new(None);
            let listener = &listener;
            let requests = dope_fiber::fiber!('_ => async move {
                let waiting = Cell::new(0);
                let canceled = Cell::new(false);
                let mut pool = batch::Pool::<2>::acquire().await.expect("request task pool");
                batch::Join::from_fn(&mut pool, |index| {
                    Cancel::new(
                        client.get(WAIT_PATHS[index.get()]),
                        || client.connections() != 0 && !canceled.replace(true),
                        || {
                            waiting.set(waiting.get() + 1);
                            if waiting.get() == 2 {
                                listener.set(Some(TcpAcceptor::bind(address).expect("start peer")));
                            }
                        },
                    )
                }).await
            });
            let peer = dope_fiber::fiber!('_ => async move {
                let listener = loop {
                    if let Some(listener) = listener.take() { break listener; }
                    Yield::new().await;
                };
                let stream = loop {
                    if let Some(stream) = listener.try_accept().expect("accept client") {
                        break stream;
                    }
                    Yield::new().await;
                };
                stream.nonblock(true);
                let mut conn = peer::Conn::new(&stream);
                let path = loop {
                    match conn.try_request() {
                        Ok(Some(request)) => break request.target().to_owned(),
                        Ok(None) => panic!("missing request"),
                        Err(peer::Error::Io(Error::Syscall(error))) if error.is_block() => {
                            Yield::new().await;
                        }
                        Err(error) => panic!("request: {error:?}"),
                    }
                };
                let mut response = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".as_slice();
                while !response.is_empty() {
                    match stream.write(response) {
                        Ok(0) => panic!("write zero"),
                        Ok(written) => response = &response[written..],
                        Err(Error::Syscall(error)) if error.is_block() => Yield::new().await,
                        Err(error) => panic!("response: {error:?}"),
                    }
                }
                loop {
                    match conn.try_request() {
                        Ok(None) => break,
                        Ok(Some(_)) => panic!("duplicate request"),
                        Err(peer::Error::Io(Error::Syscall(error))) if error.is_block() => {
                            Yield::new().await;
                        }
                        Err(error) => panic!("request end: {error:?}"),
                    }
                }
                path
            });
            let result = scope.app.drive(Race::new(deadline, Join::new(peer, requests)))
                .expect("drive request tasks");
            let Either::Right((wire, replies)) = result else {
                panic!("dispatch wake lost");
            };
            let mut ready = replies.expect("join request tasks").enumerate()
                .filter_map(|(index, reply)| reply.map(|reply| (index, reply)));
            let (index, reply) = ready.next().expect("surviving request");
            assert_eq!(reply.expect("queued response").status().as_u16(), 200);
            assert!(ready.next().is_none(), "one notified request canceled");
            assert_eq!(wire, WAIT_PATHS[index]);
        }),
&mut Shutdown,
).unwrap_or_else(|cause| panic!("{}: {:?}", "client shutdown", cause.cause()));
}

#[test]
fn dynamic_survives_cancel() {
    AcceptScript::with(
        |acceptor| -> Result<String, peer::Error> {
            let stream = acceptor.accept()?;
            let mut conn = peer::Conn::new(&stream);
            let held = conn.try_request()?.expect("held request");
            assert_eq!(held.target(), "/held");
            conn.write_all(WAIT_RESPONSE)?;
            let path = conn
                .try_request()?
                .expect("surviving request")
                .target()
                .to_owned();
            conn.write_all(WAIT_RESPONSE)?;
            assert!(conn.try_request()?.is_none(), "duplicate request");
            Ok(path)
        },
        |server| {
            let path =
                origins::Plan::new(Config::new(server.addr().to_string()).inflight(1), 1, 8, 1)
                    .expect("client plan")
                    .enter(
                        (),
                        |mut scope| {
                            Ok::<_, Infallible>({
                                let client = scope.handle;
                                let mut held = scope
                                    .app
                                    .drive(client.stream_get("/held"))
                                    .expect("drive held request")
                                    .expect("held stream");
                                let head = scope
                                    .app
                                    .drive(&mut held)
                                    .expect("drive held response")
                                    .expect("response head")
                                    .expect("held response");
                                assert!(matches!(head, response::Event::Head(_)));
                                drop(head);
                                let waiting = Cell::new(0);
                                let released = Cell::new(false);
                                let canceled = Cell::new(false);
                                let gate = Cell::<Option<Waker<'_>>>::new(None);
                                let mut pool = scope
                                    .app
                                    .drive(batch::Pool::<2>::acquire())
                                    .expect("drive task pool")
                                    .expect("request task pool");
                                let waits = batch::Join::from_fn(&mut pool, |index| {
                                    Cancel::new(
                                        client.get(WAIT_PATHS[index.get()]),
                                        || released.get() && !canceled.replace(true),
                                        || {
                                            waiting.set(waiting.get() + 1);
                                            if waiting.get() == 2
                                                && let Some(wake) = gate.take()
                                            {
                                                wake.wake();
                                            }
                                        },
                                    )
                                });
                                let waiting = &waiting;
                                let released = &released;
                                let gate = &gate;
                                let release = dope_fiber::fiber!('_ => async move {
                                    let ready = PollFn::new(move |cx| {
                                        if waiting.get() == 2 {
                                            Poll::Ready(())
                                        } else {
                                            gate.set(Some(cx.waker()));
                                            Poll::Pending
                                        }
                                    });
                                    ready.await;
                                    while let Some(event) = (&mut held).await {
                                        event.expect("held response event");
                                    }
                                    released.set(true);
                                });
                                let deadline = client
                                    .sleep(Duration::from_secs(3))
                                    .expect("request deadline");
                                let requests = Join::new(release, waits);
                                let result = scope
                                    .app
                                    .drive(Race::new(deadline, requests))
                                    .expect("drive request tasks");
                                let Either::Right(((), replies)) = result else {
                                    panic!("dynamic dispatch wake lost");
                                };
                                assert!(canceled.get(), "notified request cancellation reached");
                                let mut ready = replies
                                    .expect("join request tasks")
                                    .enumerate()
                                    .filter_map(|(index, reply)| reply.map(|reply| (index, reply)));
                                let (index, reply) = ready.next().expect("surviving request");
                                assert_eq!(reply.expect("queued response").status().as_u16(), 200);
                                assert!(ready.next().is_none(), "one notified request canceled");
                                WAIT_PATHS[index]
                            })
                        },
                        &mut Shutdown,
                    )
                    .unwrap_or_else(|cause| panic!("{}: {:?}", "client shutdown", cause.cause()));
            assert_eq!(
                server
                    .finish()
                    .expect("peer thread")
                    .expect("peer requests"),
                path
            );
        },
    )
    .expect("start peer");
}
