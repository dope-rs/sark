use crate::common::Probe as _;
pub mod common;

use std::{cell::Cell, task::Poll};

use common::grpc::{
    clients,
    native::{Peer, UNIMPLEMENTED_RESPONSE, ZERO_WINDOW},
};
use dope::core::io::socket::Listener;
use dope_fiber::task::{PollFn, batch, context};
use dope_test::turn;
use sark_grpc::{client::manifold::Error, details::Diagnostic, encode::Bytes, metadata::Metadata};
use sark_h2::{
    conn,
    frame::{numbers::ErrorCode, payload::Payload},
};

#[test]
fn finish_wakes_sender() {
    let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native H2 peer");
    use sark_grpc::client::config::{Input, Limits, Output};
    let defaults = Input::default();
    let limits = Limits::try_new(
        2,
        Limits::default().bytes(),
        Input::try_new(
            1,
            1,
            defaults.messages(),
            defaults.segments(),
            defaults.bytes(),
        )
        .expect("one completion"),
        Output::try_new(1).expect("one output owner"),
    )
    .expect("limits");
    let (result, finished, quiet) = clients::Plan::new(listener.local_addr(), limits, 2)
        .expect("client plan")
        .enter_peer(
            listener,
            |cause| cause.eliminate(),
            |app, client, listener| {
                turn::TEST
                    .try_run(app, client.wait_active())
                    .expect("client drive")
                    .expect("active connection");
                let mut peer = turn::TEST
                    .try_run(app, Peer::accept(listener, ZERO_WINDOW))
                    .expect("zero-window SETTINGS handshake");
                let metadata = Metadata::new();
                let mut request = turn::TEST
                    .try_run(app, client.open_request(b"/proof/Reset", None, &metadata))
                    .expect("request drive")
                    .expect("request admission");
                turn::TEST
                    .try_run(app, request.send(Bytes, b"queued"))
                    .expect("send drive")
                    .expect("occupy sole request owner");
                let mut second = turn::TEST
                    .try_run(app, client.open_request(b"/proof/Blocked", None, &metadata))
                    .expect("second request drive")
                    .expect("second request admission");
                for expected in [1, 3] {
                    let observe = &mut peer;
                    let id = turn::TEST
                        .try_run(
                            app,
                            dope_fiber::fiber!('_ => async move {
                                loop {
                                    if let Some(id) = observe.next(|frame| match frame {
                                        Payload::Headers(head) => Some(head.stream_id()),
                                        _ => None,
                                    }).await {
                                        break id;
                                    }
                                }
                            }),
                        )
                        .expect("request headers");
                    assert_eq!(id.into_u32(), expected);
                }
                turn::TEST
                    .try_run(app, peer.write(UNIMPLEMENTED_RESPONSE))
                    .expect("terminal response fills unary completion slot");
                turn::TEST
                    .try_run(app, peer.write(&[0, 0, 0, 0, 0, 0, 0, 0, 1]))
                    .expect("empty DATA before response HEADERS");
                let observe = &mut peer;
                let reset = turn::TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                loop {
                    if let Some(reset) = observe.next(|frame| match frame {
                        Payload::RstStream(reset) => Some((reset.stream_id(), reset.error())),
                        _ => None,
                    }).await {
                        break reset;
                    }
                }
            })).expect("native rejection retires stream before finish");
                assert_eq!(reset.0.into_u32(), 1);
                assert_eq!(reset.1, ErrorCode::ProtocolError);
                let mut left = 16;
                let quiet = turn::TEST
                    .try_run(
                        app,
                        PollFn::new(|ctx: &mut context::Context<'_, '_>| {
                            let ready = ctx.driver().driver_ref().ready().has_ready();
                            if !ready || left == 0 {
                                return Poll::Ready(!ready);
                            }
                            left -= 1;
                            ctx.wake();
                            Poll::Pending
                        }),
                    )
                    .expect("observe scheduler with blocked reset and silent peer");
                let finished = Cell::new(false);
                let seen = &finished;
                let send = &mut second;
                let result = turn::TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                    let mut pool = batch::Pool::<2>::acquire().await.expect("two task slots");
                    let tasks = [(None, Some(send)), (Some(request), None)];
                    batch::Join::from_map(&mut pool, tasks, |(request, send)| {
                        dope_fiber::fiber!('_ => async move {
                            if let Some(send) = send {
                                send.send(Bytes, b"waiting").await
                                    .expect("released request owner wakes sender");
                                assert!(seen.get(), "sender waits until finish releases the owner");
                            }
                            if let Some(request) = request {
                                let error = request.finish(Bytes).await.err().expect("native reset retired the stream");
                                assert!(matches!(error, Error::Protocol(status) if matches!(
                                    Diagnostic::from(&status),
                                    Diagnostic::Settle {
                                        terminal: conn::Error::InactiveStream(primary),
                                        stream,
                                    } if *primary == stream
                                )));
                                seen.set(true);
                            }
                        })
                    }).await.expect("independently scheduled send and finish");
                }));
                (result, finished.get(), quiet)
            },
        )
        .expect("client runtime");
    assert!(finished, "finish failed after releasing its queued owner");
    assert!(
        quiet,
        "blocked reset must stop reactivating without new input or output"
    );
    result.expect("failed finish must wake a sender waiting for its released owner");
}

#[test]
fn pending_reuse() {
    use sark_grpc::{
        Code, Reason,
        client::config::{Input, Limits, Output},
    };

    let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native H2 peer");
    let limits = Limits::try_new(
        2,
        1,
        Input::default(),
        Output::try_new(1).expect("one owner"),
    )
    .expect("one pending request");
    clients::Plan::new(listener.local_addr(), limits, 2)
        .expect("client plan")
        .enter_peer(
            listener,
            |cause| cause.eliminate(),
            |app, client, listener| {
                turn::TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                    client.wait_active().await.expect("active connection");
                    let _peer = Peer::accept(listener, ZERO_WINDOW).await;
                    let metadata = Metadata::new();
                    let mut first = client.open_request(b"/proof/Full", None, &metadata)
                        .await.expect("first request");
                    first.send(Bytes, b"").await.expect("only the gRPC header stays queued");
                    let result = turn::TEST.poll_once(first.send(Bytes, b"x")).await;
                    assert!(matches!(result, Some(Err(Error::Protocol(status))) if matches!(
                        Diagnostic::from(&status),
                        Diagnostic::Local {
                            code: Code::ResourceExhausted,
                            reason: Reason::PendingRequests,
                        }
                    )));
                    let mut next = client.open_request(b"/proof/Reuse", None, &metadata)
                        .await.expect("next request");
                    turn::TEST.poll_once(next.send(Bytes, b"x")).await
                        .expect("owner released").expect("pending slot released");
                })).expect("request queue drive");
            },
        )
        .expect("client runtime");
}
