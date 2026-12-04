pub mod common;

use std::convert::Infallible;

use common::{
    codec::Bytes,
    grpc::{
        call::egress::{capacity::try_window, reply::Reply},
        session::{StreamReq, SumReply, SumRequest},
        settings::Settings,
        wire::Peer,
    },
};
use dope::manifold::network::listener::handler::failures;
use dope_test::harness::server::Pair;
use prost::Message as _;
use sark_core::manifold::stream::Boundary;
use sark_grpc::{
    Code, Status,
    message::Compression,
    server::{
        Bank,
        config::{Limits, Output},
    },
};
use sark_h2::{
    conn::{config, event::Event},
    frame::numbers::ErrorCode,
};

#[test]
fn impossible_capacity() {
    let pair = Pair::bind().expect("capacity server");
    let settings = Settings::new(
        pair.addr(),
        Limits::default().with_output(Output::try_new(1, 5).expect("empty message capacity")),
    );
    pair.run(
        move |context, listener| {
            let bank =
                Bank::try_new(settings.connections.count(), settings.limits).expect("server bank");
            let retired = settings
                .try_serve(&bank, context, listener, failures::Close, |native| {
                    assert!(matches!(&native, Ok(Ok(Ok(Ok(()))))), "{native:?}");
                })
                .expect("server");
            assert!(retired.is_empty(), "unexpected retirement: {retired:?}");
            Ok::<_, Infallible>(())
        },
        |address| {
            let mut peer = Peer::try_config(address, config::Config::default()).expect("peer");
            let sum = SumRequest { a: 1, b: 1 }.encode_to_vec();
            let reply = Reply::try_reuse(
                &mut peer,
                b"/benchmark.BenchmarkService/GetSum",
                &[&sum],
                true,
            )
            .expect("terminal capacity response");
            assert_eq!(
                reply.status().expect("status").code(),
                Code::ResourceExhausted
            );
            assert!(reply.messages.is_empty());

            let stream = StreamReq {
                a: 0,
                b: 0,
                count: 2,
            }
            .encode_to_vec();
            let reply = Reply::try_reuse(
                &mut peer,
                b"/benchmark.BenchmarkService/StreamSum",
                &[&stream],
                true,
            )
            .expect("one fitting message before the failed message");
            assert_eq!(reply.messages, [SumReply { result: 0 }.encode_to_vec()]);
            assert_eq!(
                reply.status().expect("status").code(),
                Code::ResourceExhausted
            );
        },
    )
    .expect("impossible capacity");
}

#[test]
fn released_waiters() {
    for cancel in [false, true] {
        let pair = Pair::bind().expect("waiter server");
        let settings = Settings::new(
            pair.addr(),
            Limits::default().with_output(Output::try_new(1, 7).expect("one response capacity")),
        );
        pair.run(
            move |context, listener| {
                let bank = Bank::try_new(settings.connections.count(), settings.limits)
                    .expect("server bank");
                let retired = settings.try_serve(&bank, context, listener, failures::Close, |native| {
                    assert!(matches!(&native, Ok(Ok(Ok(Ok(()))))), "{native:?}");
                }).expect("server");
                assert!(retired.is_empty(), "unexpected retirement: {retired:?}");
                Ok::<_, Infallible>(())
            },
            move |address| {
                let mut peer = Peer::try_config(address, config::Config::default()).expect("peer");
                peer.try_flush().expect("client settings");
                try_window(&mut peer.socket, 0).expect("retain all response bytes");
                let mut ids = Vec::new();
                for message in [
                    StreamReq { a: 0, b: 0, count: 6 },
                    StreamReq { a: 100, b: 0, count: 2 },
                ] {
                    let id = peer.client.streams().headers().request_key(
                        Peer::try_headers(b"/benchmark.BenchmarkService/StreamSum").expect("headers"),
                        Boundary::More,
                    ).expect("streaming request");
                    let mut wire = Vec::new();
                    Bytes::try_frame(Compression::Plain, &message.encode_to_vec(), &mut wire)
                        .expect("request message");
                    assert!(matches!(
                        peer.client.streams().try_send(id.id(), &wire, Boundary::End).expect("request"),
                        std::ops::ControlFlow::Continue(count) if count == wire.len()
                    ));
                    ids.push(id);
                }
                peer.try_flush().expect("both requests");
                let mut heads = [false; 2];
                while !heads.into_iter().all(|seen| seen) {
                    peer.try_read().expect("response headers");
                    while let Some(event) = peer.client.next() {
                        match event.get() {
                            Event::Head { stream_id: stream, .. } => {
                                let index = ids.iter().position(|id| id.id() == stream.id())
                                    .expect("response stream");
                                heads[index] = true;
                            }
                            Event::Data { .. } => panic!("zero window"),
                            Event::StreamReset { .. } => panic!("unexpected reset"),
                            _ => {}
                        }
                        event.discard();
                    }
                    peer.try_flush().expect("settings acknowledgement");
                }
                if cancel {
                    peer.client.streams().try_cancel(ids[0], ErrorCode::Cancel)
                        .expect("release original response owner");
                    peer.try_flush().expect("cancel held stream");
                }
                try_window(&mut peer.socket, 64).expect("release output credit");
                let mut bodies = [Vec::new(), Vec::new()];
                let mut done = [cancel, false];
                while !done.into_iter().all(|seen| seen) {
                    peer.try_read().expect("resumed output");
                    while let Some(event) = peer.client.next() {
                        match event.get() {
                            Event::Data { stream_id: stream, data, .. } => {
                                let index = ids.iter().position(|id| id.id() == stream.id())
                                    .expect("response stream");
                                for part in data.chunks() {
                                    bodies[index].extend_from_slice(part);
                                }
                            }
                            Event::Trailers { stream_id: stream, head, boundary: Boundary::End } => {
                                let index = ids.iter().position(|id| id.id() == stream.id())
                                    .expect("terminal stream");
                                assert_eq!(Status::from_fields(head.fields()).expect("status").code(), Code::Ok);
                                assert!(!done[index], "one terminal status");
                                if index == 1 && !cancel {
                                    assert!(bodies[0].len() < 40, "probe waits for the entire flood");
                                }
                                done[index] = true;
                            }
                            Event::StreamReset { .. } => panic!("unexpected reset"),
                            _ => {}
                        }
                        event.discard();
                    }
                    peer.try_flush().expect("response credit");
                }
                assert_eq!(Bytes::try_messages(&bodies[1]).expect("probe messages"), [
                    SumReply { result: 100 }.encode_to_vec(),
                    SumReply { result: 101 }.encode_to_vec(),
                ]);
                if !cancel {
                    assert_eq!(Bytes::try_messages(&bodies[0]).expect("flood messages"),
                        (0..6).map(|result| SumReply { result }.encode_to_vec()).collect::<Vec<_>>());
                }
                let sum = SumRequest { a: 1, b: 2 }.encode_to_vec();
                let reply = Reply::try_reuse(
                    &mut peer, b"/benchmark.BenchmarkService/GetSum", &[&sum], true,
                ).expect("output capacity reusable");
                assert_eq!(reply.status().expect("status").code(), Code::Ok);
                assert_eq!(reply.messages, [SumReply { result: 3 }.encode_to_vec()]);
            },
        ).expect("waiter retirement");
    }
}
