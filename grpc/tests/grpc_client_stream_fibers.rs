pub mod common;

use common::{
    codec::Bytes,
    grpc::{
        clients,
        session::{StreamReq, SumReply, SumRequest},
        settings::Settings,
    },
};
use dope::manifold::network::listener::handler::failures;
use dope_test::{fibers, harness::server::Pair};
use o3::{alloc, base::Either};
use prost::bytes::Buf as _;
use sark_grpc::{
    Code, Reason,
    client::{config, manifold::Error, receive::Decoded},
    details::Diagnostic,
    encode::Prost,
    metadata::Metadata,
    server::{Bank, config::Limits},
};

#[test]
fn admission_and_retirement() {
    let pair = Pair::bind().expect("gRPC server");
    let server = Settings::new(pair.addr(), Limits::default());
    pair.run(
        move |context, listener| {
            let bank = Bank::try_new(server.connections.count(), server.limits)?;
            let retired = server.try_serve(&bank, context, listener, failures::Close).expect("gRPC server runtime");
            assert!(retired.is_empty(), "unexpected server retirement: {retired:?}");
            Ok::<_, alloc::Error>(())
        },
        |address| {
            let limits = config::Limits::default()
                .try_calls(1).expect("one call");
            let mut retired = clients::Shutdown(None);
            clients::Plan::new(address, limits, 1).expect("gRPC client plan")
                .enter(|app, client| {
                    fibers::TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                        client.wait_active().await.expect("active gRPC connection");
                        let metadata = Metadata::new();
                        let request = SumRequest { a: 1, b: 2 };
                        let path = b"/benchmark.BenchmarkService/GetSum";
                        assert!(fibers::TEST.poll_once(
                            client.unary(path, None, &metadata, Prost::<SumRequest, SumReply>::new(), &request),
                        ).await.is_none());
                        let response = client.unary(path, None, &metadata, Prost::<SumRequest, SumReply>::new(), &request)
                            .await.expect("canceled call releases admission");
                        assert_eq!(response.result, 3);
                        drop(response);
                        let result = client.unary(
                            path, None, &metadata,
                            Prost::<SumRequest, common::messages::Packet>::new(), &request,
                        ).await;
                        assert!(matches!(
                            result, Err(Error::Protocol(status))
                                if matches!(Diagnostic::from(&status), Diagnostic::Decode(_))
                        ));
                        let request = StreamReq { a: 2, b: 3, count: 2 };
                        let mut response = client.stream(
                            b"/benchmark.BenchmarkService/StreamSum", None, &metadata,
                            Prost::<StreamReq>::new(), &request,
                        ).await.expect("stream after unary retirement");
                        let mut results = Vec::new();
                        loop {
                            let event = response.recv(Prost::<SumReply>::new()).await.expect("response");
                            match &*event {
                                Decoded::Headers { .. } => {}
                                Decoded::Message { message } => results.push(message.result),
                                Decoded::Trailers { status } => {
                                    assert_eq!(status.code(), Code::Ok);
                                    break;
                                }
                            }
                        }
                        assert_eq!(results, [5, 6]);
                    })).expect("native typed roundtrip");
                }, &mut retired,
                    |native| native.expect("native gRPC runtime"),
                )
                .expect("gRPC client runtime");
            assert!(retired.0.is_none(), "unexpected client retirement: {:?}", retired.0);
        },
    ).expect("manifold roundtrip");
}

#[test]
fn tiny_input_progress() {
    for (capacity, bytes) in [(0, 0), (1, 2), (2, 2)] {
        let pair = Pair::bind().expect("gRPC server");
        let server = Settings::new(pair.addr(), Limits::default());
        pair.run(
            move |context, listener| {
                let bank = Bank::try_new(server.connections.count(), server.limits)?;
                let retired = server.try_serve(&bank, context, listener, failures::Close).expect("gRPC server runtime");
                assert!(retired.is_empty(), "unexpected server retirement: {retired:?}");
                Ok::<_, alloc::Error>(())
            },
            |address| {
                use sark_grpc::client::config::{Input, Limits};
                let defaults = Input::default();
                let input = Input::try_new(1, 8, 1, defaults.segments(), capacity).expect("bounded input");
                let limits = Limits::default().try_calls(1).expect("one call")
                    .try_input(input).expect("input").try_bytes(bytes).expect("message");
                let mut retired = clients::Shutdown(None);
                clients::Plan::new(address, limits, 1).expect("client plan")
                    .enter(|app, client| {
                        fibers::TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                            client.wait_active().await.expect("active connection");
                            let metadata = Metadata::new();
                            let path = b"/benchmark.BenchmarkService/GetSum";
                            let empty = SumRequest { a: 0, b: 0 };
                            let response = client.unary(path, None, &metadata, Prost::<SumRequest, SumReply>::new(), &empty)
                                .await.expect("control and empty protobuf progress");
                            assert_eq!(response.result, 0);
                            drop(response);
                            let request = SumRequest { a: 1, b: 0 };
                            let result = client.unary(path, None, &metadata, Prost::<SumRequest, SumReply>::new(), &request).await;
                            if capacity == 2 {
                                assert_eq!(result.expect("two-byte message fits").result, 1);
                            } else {
                                let Error::Protocol(status) = result.err().expect("payload limit") else {
                                    panic!("expected payload error");
                                };
                                assert_eq!(status.code(), Code::ResourceExhausted);
                                if bytes == 0 {
                                    assert!(matches!(Diagnostic::from(&status), Diagnostic::Local { reason: Reason::MessageLarge, .. }));
                                } else {
                                    assert!(matches!(Diagnostic::from(&status), Diagnostic::Capacity {
                                        reason: Reason::LiveMessage, error
                                    } if error.into_parts().0.get() == 2 && error.into_parts().1 == 1));
                                }
                            }
                            let response = client.unary(path, None, &metadata, Prost::<SumRequest, SumReply>::new(), &empty)
                                .await.expect("payload release preserves control progress");
                            assert_eq!(response.result, 0);
                        })).expect("tiny input roundtrip");
                    }, &mut retired,
                        |native| native.expect("native gRPC runtime"),
                    ).expect("client runtime");
                assert!(retired.0.is_none(), "unexpected client retirement: {:?}", retired.0);
            },
        ).expect("tiny input native connection");
    }
}

#[test]
fn rejected_calls_reset() {
    use common::grpc::native::Peer;
    use dope::core::io::socket::Listener;
    use sark_core::manifold::schedule::Insert;
    use sark_h2::{
        frame::{numbers::ErrorCode, payload::Payload},
        stream::Id,
    };

    #[derive(Clone, Copy, Debug)]
    enum Method {
        Unary,
        Request,
        Bidi,
    }

    for method in [Method::Unary, Method::Request, Method::Bidi] {
        let unary = matches!(method, Method::Unary);
        let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native H2 peer");
        let limits = if unary {
            config::Limits::default()
                .try_bytes(0)
                .expect("empty messages allowed")
        } else {
            config::Limits::default()
                .try_calls(1)
                .expect("one gRPC call")
        };
        let mut retired = clients::Shutdown(None);
        clients::Plan::new(listener.local_addr(), limits, 2).expect("two H2 slots")
            .enter_peer(listener, |cause| cause.eliminate(), |app, client, listener| {
                fibers::TEST.try_run(app, client.wait_active())
                    .expect("client drive").expect("active connection");
                let mut peer = fibers::TEST.try_run(app, Peer::accept(listener, &[
                            0, 0, 0, 4, 0, 0, 0, 0, 0,
                            0, 0, 0, 4, 1, 0, 0, 0, 0,
                ])).expect("server SETTINGS and acknowledgment");
                let metadata = Metadata::new();
                let retained = if unary {
                    None
                } else {
                    let request = fibers::TEST.try_run(app,
                        client.open_request(b"/proof/Held", None, &metadata),
                    ).expect("first request drive").expect("retained first request");
                    while !fibers::TEST.try_run(app, peer.next(|frame| {
                        matches!(frame, Payload::Headers(head) if head.stream_id() == Id::FIRST_CLIENT)
                    })).expect("first request on wire") {}
                    Some(request)
                };
                let message = vec![b'x'];
                let error = match method {
                    Method::Unary => fibers::TEST.try_run(app,
                        client.unary(b"/proof/Reject", None, &metadata, Bytes, &message),
                    ).expect("rejected unary drive").err().expect("message exceeds zero-byte limit"),
                    Method::Request => fibers::TEST.try_run(app,
                        client.open_request(b"/proof/Reject", None, &metadata),
                    ).expect("rejected request drive").err().expect("gRPC slot excluded"),
                    Method::Bidi => fibers::TEST.try_run(app,
                        client.open_bidi(b"/proof/Reject", None, &metadata),
                    ).expect("rejected bidi drive").err().expect("gRPC slot excluded"),
                };
                if unary {
                    assert!(matches!(error, Error::Protocol(status) if matches!(
                        Diagnostic::from(&status),
                        Diagnostic::Local { code: Code::ResourceExhausted, reason: Reason::MessageLarge }
                    )));
                } else {
                    assert!(matches!(error, Error::Protocol(status) if status.code() == Code::Internal && matches!(
                        Diagnostic::from(&status),
                        Diagnostic::Insert {
                            cause: Insert::Excluded { stream, value: (), index: 1, capacity: 1 },
                            reset: Ok(()),
                        } if stream.id().into_u32() == 3
                    )));
                }
                let reset = fibers::TEST.try_run(app,
                    dope_fiber::fiber!('_ => async move {
                        loop {
                            if let Some(reset) = peer.next(|frame| {
                                if let Payload::RstStream(reset) = frame {
                                    Some((reset.stream_id(), reset.error()))
                                } else {
                                    None
                                }
                            }).await {
                                break reset;
                            }
                        }
                    }),
                ).expect("rejection flushes reset without another gRPC operation");
                assert_eq!(reset.0.into_u32(), if unary { 1 } else { 3 });
                assert_eq!(reset.1, if unary { ErrorCode::Cancel } else { ErrorCode::RefusedStream });
                drop(retained);
            }, &mut retired,
                |native| native.expect("native gRPC runtime"),
            )
            .expect("gRPC client runtime");
        assert!(
            retired.0.is_none(),
            "unexpected client retirement: {:?}",
            retired.0
        );
    }
}

#[test]
fn sender_cancel_progress() {
    use std::{cell::Cell, task::Poll};

    use common::{
        grpc::native::{CancelSender, Peer, Sender, ZERO_WINDOW},
        messages::{Observed, Probe},
    };
    use dope::core::executor::task::{PollFn, Race, batch};
    use dope::core::io::socket::Listener;
    use sark_h2::frame::payload::Payload;

    for sender in [Sender::Unary, Sender::Stream, Sender::Borrowed] {
        let opening = !matches!(sender, Sender::Borrowed);
        let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native H2 peer");
        use sark_grpc::client::config::{Input, Limits, Output};
        let defaults = Input::default();
        let input = Input::try_new(
            3,
            8,
            defaults.messages(),
            defaults.segments(),
            defaults.bytes(),
        )
        .expect("completion and event capacity");
        let limits = Limits::try_new(
            if opening { 2 } else { 3 },
            Limits::default().bytes(),
            input,
            Output::try_new(1).expect("one output owner"),
        )
        .expect("distinct call slots");
        let mut retired = clients::Shutdown(None);
        clients::Plan::with_waiters(listener.local_addr(), limits, limits.calls(), 2)
            .expect("two sender registrations")
            .enter_peer(listener, |cause| cause.eliminate(), |app, client, listener| {
                fibers::TEST.try_run(app, client.wait_active())
                    .expect("client drive").expect("active connection");
                let mut peer = fibers::TEST.try_run(app, Peer::accept(listener, ZERO_WINDOW))
                    .expect("zero-window SETTINGS handshake");
                let waiting = Cell::new(0);
                let waiting = &waiting;
                let calls = dope_fiber::fiber!('_ => async move {
                    let root = PollFn::new(|context| Poll::Ready(context.root_waker())).await;
                            let metadata = Metadata::new();
                            let message = Probe { encodes: Cell::new(0), bytes: vec![b'x'] };
                            let mut held = client.open_request(b"/proof/Held", None, &metadata)
                                .await.expect("retained request");
                            let mut pool = batch::Pool::<2>::acquire().await.expect("separate sender tasks");
                            if matches!(sender, Sender::Unary) {
                                held.send(Observed, &message).await.expect("occupy sole output owner");
                                let mut results = batch::Join::from_fn(&mut pool, |index| {
                                    CancelSender::new(
                                        client.unary(b"/proof/Unary", None, &metadata, Observed, &message),
                                        index.get() == 0,
                                        waiting,
                                        root,
                                    )
                                }).await.expect("notified unary senders");
                                assert!(results.next().expect("first sender").is_none());
                                let error = results.next().expect("second sender").expect("surviving notification")
                                    .err().expect("peer canceled the admitted unary");
                                assert!(matches!(error, Error::Protocol(status) if status.code() == Code::Cancelled));
                            } else if matches!(sender, Sender::Stream) {
                                held.send(Observed, &message).await.expect("occupy sole output owner");
                                let mut results = batch::Join::from_fn(&mut pool, |index| {
                                    CancelSender::new(
                                        client.stream(b"/proof/Stream", None, &metadata, Observed, &message),
                                        index.get() == 0,
                                        waiting,
                                        root,
                                    )
                                }).await.expect("notified stream senders");
                                assert!(results.next().expect("first sender").is_none());
                                let mut response = results.next().expect("second sender").expect("surviving notification")
                                    .expect("second stream admitted after waiter cancellation");
                                let error = response.recv(Bytes).await.err()
                                    .expect("peer canceled the admitted stream");
                                assert!(matches!(error, Error::Protocol(status) if status.code() == Code::Cancelled));
                            } else {
                                let mut first = client.open_request(b"/proof/First", None, &metadata)
                                    .await.expect("first retained stream");
                                let mut second = client.open_request(b"/proof/Second", None, &metadata)
                                    .await.expect("second retained stream");
                                held.send(Observed, &message).await.expect("occupy sole output owner");
                                let mut results = batch::Join::from_map(&mut pool, [(true, &mut first), (false, &mut second)], |(cancel, stream)| {
                                    CancelSender::new(stream.send(Observed, &message), cancel, waiting, root)
                                }).await.expect("notified borrowed senders");
                                assert!(results.next().expect("first sender").is_none());
                                results.next().expect("second sender").expect("surviving notification")
                                    .expect("second send admitted while both streams remain owned");
                            }
                            assert_eq!(waiting.get(), 2);
                            assert_eq!(message.encodes.get(), 2, "held owner plus sole surviving sender");
                            drop(held);
                    });
                    let release = dope_fiber::fiber!('_ => async move {
                        let mut opened = 0;
                        while opened != if opening { 1 } else { 3 } {
                            opened += usize::from(peer.next(|frame| {
                                assert!(!matches!(frame, Payload::Data(_)), "zero window retains the output owner");
                                matches!(frame, Payload::Headers(_))
                            }).await);
                        }
                        PollFn::new(|_| if waiting.get() == 2 { Poll::Ready(()) } else { Poll::Pending }).await;
                        peer.write(&[0, 0, 4, 8, 0, 0, 0, 0, 1, 0, 0, 0, 6]).await;
                        if opening {
                            loop {
                                if let Some(id) = peer.next(|frame| match frame {
                                    Payload::Headers(head) => Some(head.stream_id()),
                                    _ => None,
                                }).await {
                                    assert_eq!(id.into_u32(), 3, "canceled waiter never opened a call");
                                    peer.write(&[0, 0, 4, 3, 0, 0, 0, 0, 3, 0, 0, 0, 8]).await;
                                    break;
                                }
                            }
                        }
                        loop { peer.next(|_| ()).await; }
                    });
                let result: Result<Either<(), ()>, _> = fibers::TEST.try_run(app, Race::new(calls, release));
                assert!(matches!(result.expect("canceled notification must wake the surviving sender"), Either::Left(())));
            }, &mut retired,
                |native| native.expect("native gRPC runtime"),
            )
            .expect("gRPC client runtime");
        assert!(
            retired.0.is_none(),
            "unexpected client retirement: {:?}",
            retired.0
        );
    }
}

#[test]
fn cancel_before_refill() {
    use common::grpc::native::{
        CANCELLATION_RESPONSES, DEFAULT_SETTINGS, Peer, SIBLING_END, SIBLING_PREFIX,
    };
    use dope::core::io::socket::Listener;
    use sark_grpc::client::config::{Input, Limits};
    use sark_h2::frame::{Ack, payload::Payload};

    let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native H2 peer");
    let limits = Limits::default()
        .try_calls(4)
        .expect("four calls")
        .try_bytes(2)
        .expect("two-byte messages")
        .try_input(Input::try_new(3, 8, 2, 16, 2).expect("two retained response bytes"))
        .expect("bounded input");
    let mut retired = clients::Shutdown(None);
    clients::Plan::new(listener.local_addr(), limits, 4).expect("client plan")
        .enter_peer(listener, |cause| cause.eliminate(), |app, client, listener| {
            fibers::TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                client.wait_active().await.expect("active connection");
                let mut peer = Peer::accept(listener, DEFAULT_SETTINGS).await;
                let metadata = Metadata::new();
                let request = Vec::new();
                let queued = client.stream(b"/proof/Queued", None, &metadata, Bytes, &request)
                    .await.expect("streaming response claim");
                let mut codec = Bytes;
                let held = client.poll_unary(b"/proof/Held", None, &metadata, &mut codec, &request)
                    .await.expect("unfinished unary claim");
                let mut waiting = client.poll_unary(b"/proof/Waiting", None, &metadata, &mut codec, &request)
                    .await.expect("pending unary claim");
                let mut sibling = client.stream(b"/proof/Sibling", None, &metadata, Bytes, &request)
                    .await.expect("independent streaming claim");
                loop {
                    if peer.next(|frame| matches!(frame,
                        Payload::Headers(head) if head.stream_id().into_u32() == 7,
                    )).await {
                        break;
                    }
                }
                peer.write(CANCELLATION_RESPONSES).await;
                while !peer.next(|frame| matches!(frame,
                    Payload::Ping(ping) if ping.ack == Ack::Complete && ping.opaque == *b"cancels!",
                )).await {}
                assert!(fibers::TEST.poll_once(waiting.recv_raw()).await.is_none(), "queued input can be released");
                peer.write(SIBLING_PREFIX).await;
                while !peer.next(|frame| matches!(frame,
                    Payload::Ping(ping) if ping.ack == Ack::Complete && ping.opaque == *b"siblings",
                )).await {}
                let headers = sibling.recv(Bytes).await.expect("independent headers");
                assert!(matches!(&*headers, Decoded::Headers { .. }));
                drop(headers);
                assert!(fibers::TEST.poll_once(sibling.recv(Bytes)).await.is_none());
                drop(queued);
                drop(held);
                let response = waiting.recv_raw().await.expect("queued cancellations release both bytes before refill")
                    .into_payload().expect("successful response");
                let mut cursor = response.cursor();
                assert_eq!(cursor.remaining(), 2);
                assert_eq!([cursor.get_u8(), cursor.get_u8()], *b"ok");
                drop(response);
                peer.write(SIBLING_END).await;
                let body = sibling.recv(Bytes).await.expect("both data fragments");
                assert!(matches!(&*body, Decoded::Message { message } if message == b"zy"));
                drop(body);
                let end = sibling.recv(Bytes).await.expect("independent trailers");
                assert!(matches!(&*end, Decoded::Trailers { status } if status.code() == Code::Ok));
            })).expect("cancellation batch completes");
        }, &mut retired,
            |native| native.expect("native gRPC runtime"),
        )
        .expect("gRPC client runtime");
    assert!(
        retired.0.is_none(),
        "unexpected client retirement: {:?}",
        retired.0
    );
}

#[test]
fn native_send_backpressure() {
    use common::grpc::native::{CANCELLATION_RESPONSES, DEFAULT_SETTINGS, Peer};
    use dope::core::io::socket::Listener;
    use dope::manifold::network::client::topology::plan;
    use dope::net::link::egress::{Config, Credit, Entries, Resident};
    use sark_h2::frame::payload::Payload;
    use std::time::Duration;

    let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native H2 peer");
    let limits = config::Limits::default().try_calls(3).expect("three calls");
    let mut channel = clients::Plan::new(listener.local_addr(), limits, 3).expect("client plan");
    let retry = plan::Spec::new(Duration::from_millis(200), Duration::from_secs(1)).expect("retry");
    let limit = Config::shared(Credit::new(Entries::new(1), Resident::new(u32::MAX)));
    channel.setup = plan::Plan::new(1, retry.with_egress(limit)).expect("one native entry");
    let mut retired = clients::Shutdown(None);
    channel.enter_peer(listener, |cause| cause.eliminate(), |app, client, peer| {
        fibers::TEST.try_run(app, dope_fiber::fiber!('_ => async move {
            client.wait_active().await.expect("active connection");
            let mut peer = Peer::accept(peer, DEFAULT_SETTINGS).await;
            let mut calls = Vec::new();
            let metadata = Metadata::new();
            for body in [vec![], vec![b'x'], vec![]] {
                calls.push(client.poll_unary(b"/proof/Send", None, &metadata, &mut Bytes, &body)
                    .await.expect("queued unary request"));
            }
            for (stream, expected) in [(1, &b"\0\0\0\0\0"[..]), (3, b"\0\0\0\0\x01x"), (5, b"\0\0\0\0\0")] {
                while !peer.next(|frame| match frame {
                    Payload::Data(data) => {
                        assert_eq!(data.stream_id().into_u32(), stream);
                        assert_eq!(data.payload(), expected);
                        true
                    }
                    _ => false,
                }).await {}
            }
            peer.write(CANCELLATION_RESPONSES).await;
            let mut last = calls.pop().expect("third request");
            let response = last.recv_raw().await.expect("response after native refill")
                .into_payload().expect("successful response");
            assert_eq!(response.cursor().chunk(), b"ok");
        })).expect("backpressured connection");
    }, &mut retired, |native| native.expect("native runtime")).expect("client runtime");
    assert!(retired.0.is_none());
}

#[test]
fn split_cancel_reuse() {
    use common::grpc::native::{
        Peer, SPLIT_RETAINED_RESPONSE, SPLIT_REUSED_RESPONSE, UNIMPLEMENTED_RESPONSE, ZERO_WINDOW,
    };
    use dope::core::io::socket::Listener;
    use sark_grpc::client::config::{Input, Limits, Output};
    use sark_h2::frame::{numbers::ErrorCode, payload::Payload};

    for reverse in [false, true] {
        let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native H2 peer");
        let limits = Limits::try_new(
            2,
            1,
            Input::try_new(1, 4, 1, 8, 1).expect("two streaming response claims"),
            Output::try_new(1).expect("one request owner"),
        )
        .expect("bounded client");
        let mut retired = clients::Shutdown(None);
        clients::Plan::new(listener.local_addr(), limits, 2).expect("client plan")
            .enter_peer(listener, |cause| cause.eliminate(), |app, client, listener| {
                fibers::TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                    client.wait_active().await.expect("active connection");
                    let mut peer = Peer::accept(listener, ZERO_WINDOW).await;
                    let metadata = Metadata::new();
                    let retained = client.open_bidi(b"/proof/Retained", None, &metadata)
                        .await.expect("first response claim").await.expect("closed request half");
                    let old = client.open_bidi(b"/proof/Old", None, &metadata)
                        .await.expect("second response claim");
                    let (mut send, mut response) = old.split().expect("split authority");
                    let message = b"x".to_vec();
                    send.send(Bytes, &message).await.expect("zero window retains sole request owner");
                    while !peer.next(|frame| matches!(frame,
                        Payload::Headers(head) if head.stream_id().into_u32() == 3,
                    )).await {}
                    peer.write(SPLIT_RETAINED_RESPONSE).await;
                    peer.write(UNIMPLEMENTED_RESPONSE).await;
                    loop {
                        let result = response.recv(Bytes).await;
                        if let Err(Error::Protocol(status)) = &result {
                            assert_eq!(status.code(), Code::Unimplemented);
                            break;
                        }
                        let event = result.expect("old terminal response");
                        assert!(!matches!(&*event, Decoded::Trailers { .. }));
                    }
                    let mut live = client.open_bidi(b"/proof/Reused", None, &metadata)
                        .await.expect("terminal consumption frees the only response claim");
                    assert!(fibers::TEST.poll_once(live.send(Bytes, &message)).await.is_none());
                    if reverse {
                        drop(response);
                        drop(send);
                    } else {
                        drop(send);
                        drop(response);
                    }
                    live.send(Bytes, &message).await.expect("old split cancellation releases request owner");
                    while !peer.next(|frame| {
                        if let Payload::RstStream(frame) = frame {
                            assert_eq!(frame.stream_id().into_u32(), 3);
                            assert_eq!(frame.error(), ErrorCode::Cancel);
                            true
                        } else {
                            false
                        }
                    }).await {}
                    peer.write(SPLIT_REUSED_RESPONSE).await;
                    loop {
                        let event = live.recv(Bytes).await.expect("reused response claim stays alive");
                        if let Decoded::Trailers { status } = &*event {
                            assert_eq!(status.code(), Code::Ok);
                            break;
                        }
                    }
                    drop(retained);
                })).expect("both split drop orders preserve the reused call");
            }, &mut retired,
                |native| native.expect("native gRPC runtime"),
            )
            .expect("gRPC client runtime");
        assert!(
            retired.0.is_none(),
            "unexpected client retirement: {:?}",
            retired.0
        );
    }
}
