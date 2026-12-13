use crate::common::Probe as _;
use crate::common::support::grpc::{
    clients,
    codec::Matches as _,
    messages::Packet,
    native,
    session::{StreamReq, SumReply, SumRequest},
    settings::Settings,
};
use dope_test::{harness::server::Pair, turn};
use o3::{base::Either, depot::array::raw::BitIndex as _};
use prost::bytes::Buf as _;
use sark_fiber::exec::Task;
use sark_grpc::{
    Code, Reason,
    client::{config, manifold::Error, receive::Decoded},
    details::Diagnostic,
    encode::{Bytes, Prost},
    metadata::Metadata,
    server::config::Limits,
};

#[test]
fn admission_and_retirement() {
    let pair = Pair::bind().expect("gRPC server");
    let server = Settings::new(pair.addr(), Limits::default());
    pair.check(
        move |context, listener| server.try_serve(context, listener, ()),
        |address| {
            let defaults = config::Limits::default();
            let limits = config::Limits::try_new(1, defaults.bytes(), defaults.input(), defaults.output())
                .expect("one call");
            clients::Plan::new(address, limits, 1).expect("gRPC client plan")
                .enter(|app, client| {
                    turn::TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                        Task(client.wait_active()).await.expect("active gRPC connection");
                        let metadata = Metadata::new();
                        let request = SumRequest { a: 1, b: 2 };
                        let path = b"/benchmark.BenchmarkService/GetSum";
                        assert!(turn::TEST.poll_once(
                            Task(client.unary(path, None, &metadata, Prost::<SumRequest, SumReply>::new(), &request)),
                        ).await.is_none());
                        let response = Task(client.unary(path, None, &metadata, Prost::<SumRequest, SumReply>::new(), &request))
                            .await.expect("canceled call releases admission");
                        assert_eq!(response.result, 3);
                        drop(response);
                        let result = Task(client.unary(
                            path, None, &metadata,
                            Prost::<SumRequest, Packet>::new(), &request,
                        )).await;
                        assert!(matches!(
                            result, Err(Error::Protocol(status))
                                if matches!(Diagnostic::from(&status), Diagnostic::Decode(_))
                        ));
                        let request = StreamReq { a: 2, b: 3, count: 2 };
                        let mut response = Task(client.stream(
                            b"/benchmark.BenchmarkService/StreamSum", None, &metadata,
                            Prost::<StreamReq>::new(), &request,
                        )).await.expect("stream after unary retirement");
                        let mut results = Vec::new();
                        loop {
                            let event = Task(response.recv(Prost::<SumReply>::new())).await.expect("response");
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
                })
                .expect("gRPC client runtime");
        },
        |result| result.expect("gRPC server"),
    ).expect("manifold roundtrip");
}

#[test]
fn tiny_input_progress() {
    for (capacity, bytes) in [(0, 0), (1, 2), (2, 2)] {
        let pair = Pair::bind().expect("gRPC server");
        let server = Settings::new(pair.addr(), Limits::default());
        pair.check(
            move |context, listener| server.try_serve(context, listener, ()),
            |address| {
                use sark_grpc::client::config::{Input, Limits};
                let defaults = Input::default();
                let input = Input::try_new(1, 8, 1, defaults.segments(), capacity).expect("bounded input");
                let limits = Limits::try_new(1, bytes, input, Default::default()).expect("limits");
                clients::Plan::new(address, limits, 1).expect("client plan")
                    .enter(|app, client| {
                        turn::TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                            Task(client.wait_active()).await.expect("active connection");
                            let metadata = Metadata::new();
                            let path = b"/benchmark.BenchmarkService/GetSum";
                            let empty = SumRequest { a: 0, b: 0 };
                            let response = Task(client.unary(path, None, &metadata, Prost::<SumRequest, SumReply>::new(), &empty))
                                .await.expect("control and empty protobuf progress");
                            assert_eq!(response.result, 0);
                            drop(response);
                            let request = SumRequest { a: 1, b: 0 };
                            let result = Task(client.unary(path, None, &metadata, Prost::<SumRequest, SumReply>::new(), &request)).await;
                            if capacity == 2 {
                                assert_eq!(result.expect("two-byte message fits").result, 1);
                            } else {
                                let Error::Protocol(status) = result.err().expect("payload limit") else {
                                    panic!("expected payload error");
                                };
                                assert_eq!(status.code(), Code::ResourceExhausted);
                                let Diagnostic::Capacity { reason, error } = Diagnostic::from(&status) else {
                                    panic!("expected capacity diagnostic: {status:?}");
                                };
                                let (required, available) = error.into_parts();
                                assert_eq!(reason, if bytes == 0 { Reason::RetainedCapacity } else { Reason::LiveMessage });
                                assert_eq!((required.get(), available), (2, 1));
                            }
                            let response = Task(client.unary(path, None, &metadata, Prost::<SumRequest, SumReply>::new(), &empty))
                                .await.expect("payload release preserves control progress");
                            assert_eq!(response.result, 0);
                        })).expect("tiny input roundtrip");
                    }).expect("client runtime");
            },
            |result| result.expect("gRPC server"),
        ).expect("tiny input native connection");
    }
}

#[test]
fn rejected_calls_reset() {
    use dope::core::io::socket::Listener;
    use native::Peer;
    use o3::depot::map::keyed::exact::Refusal;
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
        let defaults = config::Limits::default();
        let (calls, bytes) = if unary {
            (defaults.calls(), 0)
        } else {
            (1, defaults.bytes())
        };
        let limits = config::Limits::try_new(calls, bytes, defaults.input(), defaults.output())
            .expect("rejection limits");
        clients::Plan::new(listener.local_addr(), limits, 2).expect("two H2 slots")
            .enter_peer(listener, |cause| cause.eliminate(), |app, client, listener| {
                turn::TEST.try_run(app, Task(client.wait_active()))
                    .expect("client drive").expect("active connection");
                let mut peer = turn::TEST.try_run(app, Peer::accept(listener, &[
                            0, 0, 0, 4, 0, 0, 0, 0, 0,
                            0, 0, 0, 4, 1, 0, 0, 0, 0,
                ])).expect("server SETTINGS and acknowledgment");
                let metadata = Metadata::new();
                let retained = if unary {
                    None
                } else {
                    let request = turn::TEST.try_run(app,
                        Task(client.open_request(b"/proof/Held", None, &metadata)),
                    ).expect("first request drive").expect("retained first request");
                    while !turn::TEST.try_run(app, peer.next(|frame| {
                        matches!(frame, Payload::Headers(head) if head.stream_id() == Id::FIRST_CLIENT)
                    })).expect("first request on wire") {}
                    Some(request)
                };
                let message = vec![b'x'];
                let error = match method {
                    Method::Unary => turn::TEST.try_run(app,
                        Task(client.unary(b"/proof/Reject", None, &metadata, Bytes, &message)),
                    ).expect("rejected unary drive").err().expect("message exceeds zero-byte limit"),
                    Method::Request => turn::TEST.try_run(app,
                        Task(client.open_request(b"/proof/Reject", None, &metadata)),
                    ).expect("rejected request drive").err().expect("gRPC slot excluded"),
                    Method::Bidi => turn::TEST.try_run(app,
                        Task(client.open_bidi(b"/proof/Reject", None, &metadata)),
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
                            cause: Refusal::Outside { key, index: 1, limit: 1 },
                            reset: Ok(()),
                        } if key.id().into_u32() == 3
                    )));
                }
                let reset = turn::TEST.try_run(app,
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
            })
            .expect("gRPC client runtime");
    }
}

#[test]
fn sender_cancel_progress() {
    use std::{cell::Cell, task::Poll};

    use crate::common::support::grpc::messages::{Observed, Probe};
    use dope::core::io::socket::Listener;
    use dope_fiber::task::{PollFn, Race, batch};
    use native::{CancelSender, Peer, Sender, ZERO_WINDOW};
    use sark_h2::frame::payload::Payload;

    for sender in [Sender::Unary, Sender::Stream, Sender::Borrowed] {
        let opening = !matches!(sender, Sender::Borrowed);
        let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native H2 peer");
        use sark_grpc::client::config::{Input, Limits, Output};
        let input = Input::try_new(3, 8, 3, 16, 1024).expect("completion and event capacity");
        let limits = Limits::try_new(
            if opening { 2 } else { 3 },
            Limits::default().bytes(),
            input,
            Output::try_new(1).expect("one output owner"),
        )
        .expect("distinct call slots");
        clients::Plan::with_waiters(listener.local_addr(), limits, limits.calls(), 2)
            .expect("two sender registrations")
            .enter_peer(listener, |cause| cause.eliminate(), |app, client, listener| {
                turn::TEST.try_run(app, Task(client.wait_active()))
                    .expect("client drive").expect("active connection");
                let mut peer = turn::TEST.try_run(app, Peer::accept(listener, ZERO_WINDOW))
                    .expect("zero-window SETTINGS handshake");
                let waiting = Cell::new(0);
                let waiting = &waiting;
                let calls = dope_fiber::fiber!('_ => async move {
                    let root = PollFn::new(|context| Poll::Ready(context.root_waker())).await;
                            let metadata = Metadata::new();
                            let message = Probe { encodes: Cell::new(0), bytes: vec![b'x'] };
                            let mut held = Task(client.open_request(b"/proof/Held", None, &metadata))
                                .await.expect("retained request");
                            let mut pool = batch::Pool::<2>::acquire().await.expect("separate sender tasks");
                            if matches!(sender, Sender::Unary) {
                                Task(held.send(Observed, &message)).await.expect("occupy sole output owner");
                                let mut results = batch::Join::from_fn(&mut pool, |index| {
                                    CancelSender::new(
                                        Task(client.unary(b"/proof/Unary", None, &metadata, Observed, &message)),
                                        index.index() == 0,
                                        waiting,
                                        root,
                                    )
                                }).await.expect("notified unary senders");
                                assert!(results.next().expect("first sender").is_none());
                                let error = results.next().expect("second sender").expect("surviving notification")
                                    .err().expect("peer canceled the admitted unary");
                                assert!(matches!(error, Error::Protocol(status) if status.code() == Code::Cancelled));
                            } else if matches!(sender, Sender::Stream) {
                                Task(held.send(Observed, &message)).await.expect("occupy sole output owner");
                                let mut results = batch::Join::from_fn(&mut pool, |index| {
                                    CancelSender::new(
                                        Task(client.stream(b"/proof/Stream", None, &metadata, Observed, &message)),
                                        index.index() == 0,
                                        waiting,
                                        root,
                                    )
                                }).await.expect("notified stream senders");
                                assert!(results.next().expect("first sender").is_none());
                                let mut response = results.next().expect("second sender").expect("surviving notification")
                                    .expect("second stream admitted after waiter cancellation");
                                let error = Task(response.recv(Bytes)).await.err().expect("peer canceled the admitted stream");
                                assert!(matches!(error, Error::Protocol(status) if status.code() == Code::Cancelled));
                            } else {
                                let mut first = Task(client.open_request(b"/proof/First", None, &metadata))
                                    .await.expect("first retained stream");
                                let mut second = Task(client.open_request(b"/proof/Second", None, &metadata))
                                    .await.expect("second retained stream");
                                Task(held.send(Observed, &message)).await.expect("occupy sole output owner");
                                let mut results = batch::Join::from_map(&mut pool, [(true, &mut first), (false, &mut second)], |(cancel, stream)| {
                                    CancelSender::new(Task(stream.send(Observed, &message)), cancel, waiting, root)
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
                let result: Result<Either<(), ()>, _> = turn::TEST.try_run(app, Race::new(calls, release));
                assert!(matches!(result.expect("canceled notification must wake the surviving sender"), Either::Left(())));
            })
            .expect("gRPC client runtime");
    }
}

#[test]
fn cancel_before_refill() {
    use dope::core::io::socket::Listener;
    use native::{CANCELLATION_RESPONSES, DEFAULT_SETTINGS, Peer, SIBLING_END, SIBLING_PREFIX};
    use sark_grpc::client::config::{Input, Limits};
    use sark_h2::frame::{Ack, payload::Payload};

    let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native H2 peer");
    let input = Input::try_new(3, 8, 2, 16, 2).expect("two retained response bytes");
    let limits = Limits::try_new(4, 2, input, Default::default()).expect("bounded input");
    clients::Plan::new(listener.local_addr(), limits, 4).expect("client plan")
        .enter_peer(listener, |cause| cause.eliminate(), |app, client, listener| {
            turn::TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                Task(client.wait_active()).await.expect("active connection");
                let mut peer = Peer::accept(listener, DEFAULT_SETTINGS).await;
                let metadata = Metadata::new();
                let request = [];
                let queued = Task(client.stream(b"/proof/Queued", None, &metadata, Bytes, &request))
                    .await.expect("streaming response claim");
                let mut codec = Bytes;
                let held = Task(client.poll_unary(b"/proof/Held", None, &metadata, &mut codec, &request))
                    .await.expect("unfinished unary claim");
                let mut waiting = Task(client.poll_unary(b"/proof/Waiting", None, &metadata, &mut codec, &request))
                    .await.expect("pending unary claim");
                let mut sibling = Task(client.stream(b"/proof/Sibling", None, &metadata, Bytes, &request))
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
                assert!(turn::TEST.poll_once(Task(waiting.recv_raw())).await.is_none(), "queued input can be released");
                peer.write(SIBLING_PREFIX).await;
                while !peer.next(|frame| matches!(frame,
                    Payload::Ping(ping) if ping.ack == Ack::Complete && ping.opaque == *b"siblings",
                )).await {}
                let headers = Task(sibling.recv(Bytes)).await.expect("independent headers");
                assert!(matches!(&*headers, Decoded::Headers { .. }));
                drop(headers);
                assert!(turn::TEST.poll_once(Task(sibling.recv(Bytes))).await.is_none());
                drop(queued);
                drop(held);
                let response = Task(waiting.recv_raw()).await.expect("queued cancellations release both bytes before refill")
                    .into_decoded(&mut Bytes).expect("successful response");
                assert!(response.matches(b"ok"));
                drop(response);
                peer.write(SIBLING_END).await;
                let body = Task(sibling.recv(Bytes)).await.expect("both data fragments");
                assert!(matches!(&*body, Decoded::Message { message } if message.matches(b"zy")));
                drop(body);
                let end = Task(sibling.recv(Bytes)).await.expect("independent trailers");
                assert!(matches!(&*end, Decoded::Trailers { status } if status.code() == Code::Ok));
            })).expect("cancellation batch completes");
        })
        .expect("gRPC client runtime");
}

#[test]
fn native_send_backpressure() {
    use dope::core::io::socket::Listener;
    use dope::manifold::network::client::topology::plan;
    use dope::net::link::egress::{Config, Credit, Entries, Resident};
    use native::{CANCELLATION_RESPONSES, DEFAULT_SETTINGS, Peer};
    use sark_core::manifold::stream::Boundary;
    use sark_h2::frame::{Ack, payload::Payload};
    use std::time::Duration;

    let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("native H2 peer");
    let defaults = config::Limits::default();
    let limits = config::Limits::try_new(3, defaults.bytes(), defaults.input(), defaults.output())
        .expect("three calls");
    let mut channel = clients::Plan::new(listener.local_addr(), limits, 3).expect("client plan");
    let retry = plan::Spec::new(Duration::from_millis(200), Duration::from_secs(1)).expect("retry");
    let limit = Config::shared(Credit::new(Entries::new(1), Resident::new(u32::MAX)));
    channel.setup = plan::Plan::new(1, retry.with_egress(limit)).expect("one native entry");
    channel.enter_peer(listener, |cause| cause.eliminate(), |app, client, peer| {
        turn::TEST.try_run(app, dope_fiber::fiber!('_ => async move {
            Task(client.wait_active()).await.expect("active connection");
            let mut peer = Peer::accept(peer, DEFAULT_SETTINGS).await;
            let mut calls = Vec::with_capacity(3);
            let metadata = Metadata::new();
            for body in [b"a".as_slice(), b"xy", b""] {
                calls.push(turn::TEST.poll_once(
                    Task(client.poll_unary(b"/proof/Send", None, &metadata, &mut Bytes, body)),
                ).await.expect("queue before native drain").expect("queued unary request"));
            }
            for (stream, expected) in [
                (1, &b"\0\0\0\0\x01a"[..]),
                (3, b"\0\0\0\0\x02xy"),
                (5, b"\0\0\0\0\0"),
            ] {
                while !peer.next(|frame| match frame {
                    Payload::Data(data) => {
                        assert_eq!(data.stream_id().into_u32(), stream);
                        assert_eq!(data.boundary(), Boundary::End);
                        assert_eq!(data.payload(), expected);
                        true
                    }
                    _ => false,
                }).await {}
            }
            peer.write(CANCELLATION_RESPONSES).await;
            while !peer.next(|frame| {
                assert!(!matches!(frame, Payload::Data(_)), "duplicate request after refill");
                matches!(frame, Payload::Ping(ping) if ping.ack == Ack::Complete && ping.opaque == *b"cancels!")
            }).await {}
            let mut last = calls.pop().expect("third request");
            let response = Task(last.recv_raw()).await.expect("response after native refill")
                .into_decoded(&mut Bytes).expect("successful response");
            assert_eq!(response.cursor().chunk(), b"ok");
        })).expect("backpressured connection");
    }).expect("client runtime");
}

#[test]
fn split_cancel_reuse() {
    use dope::core::io::socket::Listener;
    use native::{
        Peer, SPLIT_RETAINED_RESPONSE, SPLIT_REUSED_RESPONSE, UNIMPLEMENTED_RESPONSE, ZERO_WINDOW,
    };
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
        clients::Plan::new(listener.local_addr(), limits, 2).expect("client plan")
            .enter_peer(listener, |cause| cause.eliminate(), |app, client, listener| {
                turn::TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                    Task(client.wait_active()).await.expect("active connection");
                    let mut peer = Peer::accept(listener, ZERO_WINDOW).await;
                    let metadata = Metadata::new();
                    let retained = Task(client.open_bidi(b"/proof/Retained", None, &metadata))
                        .await.expect("first response claim");
                    let retained = Task(retained).await.expect("closed request half");
                    let old = Task(client.open_bidi(b"/proof/Old", None, &metadata))
                        .await.expect("second response claim");
                    let (mut send, mut response) = old.split().expect("split authority");
                    let message = b"x".to_vec();
                    Task(send.send(Bytes, &message)).await.expect("zero window retains sole request owner");
                    while !peer.next(|frame| matches!(frame,
                        Payload::Headers(head) if head.stream_id().into_u32() == 3,
                    )).await {}
                    peer.write(SPLIT_RETAINED_RESPONSE).await;
                    peer.write(UNIMPLEMENTED_RESPONSE).await;
                    loop {
                        let result = Task(response.recv(Bytes)).await;
                        if let Err(Error::Protocol(status)) = &result {
                            assert_eq!(status.code(), Code::Unimplemented);
                            break;
                        }
                        let event = result.expect("old terminal response");
                        assert!(!matches!(&*event, Decoded::Trailers { .. }));
                    }
                    let mut live = Task(client.open_bidi(b"/proof/Reused", None, &metadata))
                        .await.expect("terminal consumption frees the only response claim");
                    assert!(turn::TEST.poll_once(Task(live.send(Bytes, &message))).await.is_none());
                    if reverse {
                        drop(response);
                        drop(send);
                    } else {
                        drop(send);
                        drop(response);
                    }
                    Task(live.send(Bytes, &message)).await.expect("old split cancellation releases request owner");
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
                        let event = Task(live.recv(Bytes)).await.expect("reused response claim stays alive");
                        if let Decoded::Trailers { status } = &*event {
                            assert_eq!(status.code(), Code::Ok);
                            break;
                        }
                    }
                    drop(retained);
                })).expect("both split drop orders preserve the reused call");
            })
            .expect("gRPC client runtime");
    }
}
