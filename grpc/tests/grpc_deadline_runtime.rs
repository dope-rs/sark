pub mod common;

use std::ops::ControlFlow;

use common::{
    codec::Frames as _,
    grpc::{
        session::{StreamReq, SumReply, SumRequest},
        settings::Settings,
        wire::{Peer, deadline::Response},
    },
};
use dope_test::harness::server::Pair;
use prost::Message as _;
use sark_core::manifold::stream::Boundary;
use sark_grpc::{Code, message::Compression, server::config::Limits};
use sark_h2::{
    conn::{config, event::Event},
    frame::numbers::ErrorCode,
};

#[test]
fn expiry() {
    for (timeout, partial) in [(b"0n".as_slice(), false), (b"50m", false), (b"200m", true)] {
        let pair = Pair::bind().expect("deadline listener");
        let settings = Settings::new(
            pair.addr(),
            Limits::default().try_calls(1).expect("one call"),
        );
        pair.check(
            move |context, listener| settings.try_serve(context, listener, ()),
            move |address| {
                let mut peer = Peer::try_config(address, config::Config::default()).expect("peer");
                if partial {
                    peer.try_flush().expect("client settings");
                    peer.try_window(1).expect("one byte window");
                }
                let fields = Peer::try_deadline(b"/benchmark.BenchmarkService/GetSum", timeout)
                    .expect("fields");
                let stream = peer
                    .client
                    .egress()
                    .request(fields.as_slice(), Boundary::More)
                    .expect("request");
                if partial {
                    let mut body = Vec::new();
                    body.try_frame(
                        Compression::Plain,
                        &SumRequest { a: 1, b: 0 }.encode_to_vec(),
                    )
                    .expect("frame");
                    let sent = peer
                        .client
                        .egress()
                        .try_send(stream, &body, Boundary::End)
                        .expect("complete input");
                    assert_eq!(sent, ControlFlow::Continue(body.len()));
                } else {
                    let sent = peer
                        .client
                        .egress()
                        .try_send(stream, &[0; 3], Boundary::More)
                        .expect("partial prefix");
                    assert_eq!(sent, ControlFlow::Continue(3));
                }
                let reply = Response::try_read(&mut peer, stream, None).expect("deadline terminal");
                assert_eq!(reply.trailers_only, timeout == b"0n");
                if partial {
                    assert_eq!(reply.body.len(), 1);
                    assert_eq!(reply.code, None);
                    assert_eq!(reply.reset, Some(ErrorCode::InternalError));
                    peer.try_window(64).expect("restore window");
                } else {
                    assert!(reply.body.is_empty());
                    assert_eq!(reply.code, Some(Code::DeadlineExceeded));
                    assert_eq!(reply.reset, None);
                    let end = peer
                        .client
                        .egress()
                        .try_send(stream, &[], Boundary::End)
                        .expect("finish expired upload");
                    assert_eq!(end, ControlFlow::Continue(0));
                }
                let body = SumRequest { a: 1, b: 2 }.encode_to_vec();
                let reply =
                    Response::try_reuse(&mut peer, b"/benchmark.BenchmarkService/GetSum", &[&body])
                        .expect("untimed reuse");
                assert_eq!(reply.code, Some(Code::Ok));
                assert_eq!(
                    SumReply::decode(reply.body.try_messages().expect("messages")[0])
                        .expect("sum")
                        .result,
                    3
                );
            },
            |result| result.expect("gRPC server"),
        )
        .expect("deadline lifecycle");
    }
}

#[test]
fn stream() {
    let pair = Pair::bind().expect("deadline listener");
    let settings = Settings::new(
        pair.addr(),
        Limits::default().try_calls(1).expect("one call"),
    );
    pair.check(
        move |context, listener| settings.try_serve(context, listener, ()),
        |address| {
            let mut peer = Peer::try_config(address, config::Config::default()).expect("peer");
            peer.try_flush().expect("client settings");
            let request = StreamReq {
                a: 1,
                b: 2,
                count: 2,
            };
            let mut body = Vec::new();
            body.try_frame(Compression::Plain, &request.encode_to_vec())
                .expect("request");
            let mut expected = Vec::new();
            let [first, both] = [3, 4].map(|result| {
                expected
                    .try_frame(Compression::Plain, &SumReply { result }.encode_to_vec())
                    .expect("response");
                expected.len()
            });
            for (timeout, bytes, status) in [
                (b"1s".as_slice(), 0, Some(Ok(Code::InvalidArgument))),
                (b"1H", 0, None),
                (b"200m", 0, Some(Ok(Code::DeadlineExceeded))),
                (b"1H", first, None),
                (b"200m", first, Some(Ok(Code::DeadlineExceeded))),
                (b"200m", both - 1, Some(Err(ErrorCode::InternalError))),
                (b"1H", both, Some(Ok(Code::Ok))),
            ] {
                peer.try_window(u8::try_from(bytes).expect("window"))
                    .expect("response credit");
                let fields = Peer::try_deadline(b"/benchmark.BenchmarkService/StreamSum", timeout)
                    .expect("fields");
                let key = peer
                    .client
                    .egress()
                    .request_key(fields.as_slice(), Boundary::More)
                    .expect("stream");
                let sent = peer
                    .client
                    .egress()
                    .try_send(key.id(), &body, Boundary::End)
                    .expect("complete input");
                assert_eq!(sent, ControlFlow::Continue(body.len()));
                let wire = if let Some(end) = status {
                    let reply =
                        Response::try_read(&mut peer, key.id(), None).expect("stream terminal");
                    assert_eq!(reply.trailers_only, timeout == b"1s");
                    assert_eq!(reply.code, end.ok());
                    assert_eq!(reply.reset, end.err());
                    reply.body
                } else {
                    let mut prefix = Vec::new();
                    let mut head = false;
                    while !head || prefix.len() < bytes {
                        peer.try_flush().expect("request bytes");
                        peer.try_read().expect("response prefix");
                        while let Some(event) = peer.client.next_event() {
                            match event.get() {
                                Event::Head {
                                    stream_id: id,
                                    boundary,
                                    ..
                                } => {
                                    assert_eq!(*id, key);
                                    assert_eq!(*boundary, Boundary::More);
                                    assert!(!head);
                                    head = true;
                                }
                                Event::Data {
                                    stream_id: id,
                                    data,
                                    boundary,
                                } => {
                                    assert!(head);
                                    assert_eq!(*id, key);
                                    assert_eq!(*boundary, Boundary::More);
                                    for part in data.chunks() {
                                        prefix.extend_from_slice(part);
                                    }
                                }
                                Event::Trailers { .. } | Event::StreamReset { .. } => {
                                    panic!("early terminal")
                                }
                                _ => {}
                            }
                            event.discard();
                        }
                    }
                    peer.client
                        .egress()
                        .try_cancel(key, ErrorCode::Cancel)
                        .expect("cancel before trailers");
                    peer.try_flush().expect("cancel stream");
                    prefix
                };
                assert_eq!(wire, &expected[..bytes]);
            }
        },
        |result| result.expect("gRPC server"),
    )
    .expect("stream deadlines");
}
