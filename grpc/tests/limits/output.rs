use crate::common::{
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
use sark_grpc::{
    Code, Status,
    message::Compression,
    server::config::{Limits, Output},
};
use sark_h2::{
    conn::{config, event::Event},
    frame::numbers::ErrorCode,
};

#[test]
fn impossible_capacity() {
    let pair = Pair::bind().expect("capacity server");
    let output = Output::try_new(1, 5).expect("empty message capacity");
    let limits = Limits::try_new(256, Limits::default().bytes(), Default::default(), output)
        .expect("server limits");
    let settings = Settings::new(pair.addr(), limits);
    pair.check(
        move |context, listener| settings.try_serve(context, listener, ()),
        |address| {
            let mut peer = Peer::try_config(address, config::Config::default()).expect("peer");
            for (path, input, expected) in [
                (
                    b"/benchmark.BenchmarkService/GetSum".as_slice(),
                    SumRequest { a: 1, b: 1 }.encode_to_vec(),
                    None,
                ),
                (
                    b"/benchmark.BenchmarkService/StreamSum",
                    StreamReq {
                        a: 0,
                        b: 0,
                        count: 2,
                    }
                    .encode_to_vec(),
                    Some(SumReply { result: 0 }.encode_to_vec()),
                ),
            ] {
                let reply = Response::try_reuse(&mut peer, path, &[&input]).expect("capacity");
                assert_eq!(reply.code, Some(Code::ResourceExhausted));
                assert!(
                    reply
                        .body
                        .try_messages()
                        .expect("frames")
                        .into_iter()
                        .eq(expected)
                );
            }
        },
        |result| result.expect("gRPC server"),
    )
    .expect("impossible capacity");
}

#[test]
fn released_waiters() {
    let headers = Peer::try_headers(b"/benchmark.BenchmarkService/StreamSum").expect("headers");
    let streams = [(0, 6), (100, 2)].map(|(a, count)| {
        let mut request = Vec::new();
        let message = StreamReq { a, b: 0, count };
        request
            .try_frame(Compression::Plain, &message.encode_to_vec())
            .expect("request");
        let mut response = Vec::new();
        for result in a..a + count {
            response
                .try_frame(Compression::Plain, &SumReply { result }.encode_to_vec())
                .expect("response");
        }
        (request, response)
    });
    let sum = SumRequest { a: 1, b: 2 }.encode_to_vec();
    let expected = SumReply { result: 3 }.encode_to_vec();
    for (cancel, messages, bytes) in [(false, 1, 7), (true, 1, 7), (false, 2, 10)] {
        let pair = Pair::bind().expect("waiter server");
        let output = Output::try_new(messages, bytes).expect("response capacity");
        let limits = Limits::try_new(256, Limits::default().bytes(), Default::default(), output)
            .expect("server limits");
        let settings = Settings::new(pair.addr(), limits);
        pair.check(
            move |context, listener| settings.try_serve(context, listener, ()),
            |address| {
                let mut peer = Peer::try_config(address, config::Config::default()).expect("peer");
                peer.try_flush().expect("client settings");
                peer.try_window(0).expect("retain all response bytes");
                let ids = streams.each_ref().map(|(request, _)| {
                    let id = peer
                        .client
                        .egress()
                        .request_key(headers.as_slice(), Boundary::More)
                        .expect("streaming request");
                    peer.try_send(id.id(), request, Boundary::End)
                        .expect("request");
                    id
                });
                peer.try_flush().expect("both requests");
                let index = |key| {
                    ids.iter()
                        .position(|&id| id == key)
                        .expect("response stream")
                };
                let mut heads = [false; 2];
                while !heads.into_iter().all(|seen| seen) {
                    peer.try_read().expect("response headers");
                    while let Some(event) = peer.client.next_event() {
                        match event.get() {
                            Event::Head { stream_id: id, .. } => heads[index(*id)] = true,
                            Event::Data { .. } => panic!("zero window"),
                            Event::StreamReset { .. } => panic!("unexpected reset"),
                            _ => {}
                        }
                        event.discard();
                    }
                    peer.try_flush().expect("settings acknowledgement");
                }
                if cancel {
                    peer.client
                        .egress()
                        .try_cancel(ids[0], ErrorCode::Cancel)
                        .expect("release original response owner");
                    peer.try_flush().expect("cancel held stream");
                }
                peer.try_window(64).expect("release output credit");
                let mut rest = streams.each_ref().map(|(_, response)| response.as_slice());
                let mut done = [cancel, false];
                while !done.into_iter().all(|seen| seen) {
                    peer.try_read().expect("resumed output");
                    while let Some(event) = peer.client.next_event() {
                        match event.get() {
                            Event::Data {
                                stream_id: id,
                                data,
                                ..
                            } => {
                                let body = &mut rest[index(*id)];
                                for part in data.chunks() {
                                    *body = body.strip_prefix(part).expect("response prefix");
                                }
                            }
                            Event::Trailers {
                                stream_id: id,
                                head,
                                boundary: Boundary::End,
                            } => {
                                let index = index(*id);
                                assert_eq!(
                                    Status::from_fields(head.fields()).expect("status").code(),
                                    Code::Ok
                                );
                                assert!(rest[index].is_empty(), "incomplete response");
                                assert!(!done[index], "one terminal status");
                                if index == 1 && !cancel {
                                    assert!(
                                        !rest[0].is_empty(),
                                        "probe waits for the entire flood"
                                    );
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
                let reply =
                    Response::try_reuse(&mut peer, b"/benchmark.BenchmarkService/GetSum", &[&sum])
                        .expect("output capacity reusable");
                assert_eq!(reply.code, Some(Code::Ok));
                assert_eq!(
                    reply.body.try_messages().expect("sum"),
                    [expected.as_slice()]
                );
            },
            |result| result.expect("gRPC server"),
        )
        .expect("waiter retirement");
    }
}

#[test]
fn empty_output() {
    let pair = Pair::bind().expect("one call server");
    let defaults = Limits::default();
    let limits = Limits::try_new(1, defaults.bytes(), defaults.input(), defaults.output())
        .expect("one call");
    let settings = Settings::new(pair.addr(), limits);
    pair.check(
        move |context, listener| settings.try_serve(context, listener, ()),
        |address| {
            let mut peer = Peer::try_config(address, config::Config::default()).expect("peer");
            let empty = [0; 5];
            let sum = "/benchmark.BenchmarkService/GetSum";
            let stream = "/benchmark.BenchmarkService/StreamSum";
            for (path, end, mut body, code) in [
                (sum, Boundary::End, b"".as_slice(), None),
                (
                    "/benchmark.BenchmarkService/GetSun",
                    Boundary::End,
                    b"",
                    Some("12"),
                ),
                (stream, Boundary::More, b"", Some("0")),
                (sum, Boundary::More, empty.as_slice(), Some("0")),
            ] {
                let [method, scheme, path, host, media, te] =
                    Peer::try_headers(path.as_bytes()).expect("headers");
                let fields = (
                    [method, scheme, path, host],
                    (code.is_some().then_some(media), [te]),
                );
                let id = peer.client.egress().request(fields, end).expect("reuse");
                if end == Boundary::More {
                    peer.try_send(id, &empty, Boundary::End)
                        .expect("empty request");
                }
                let status = code.map(|code| (b"grpc-status".as_slice(), code.as_bytes()));
                let mut opened = false;
                let mut done = false;
                while !done {
                    peer.try_flush().expect("request and credit");
                    peer.try_read().expect("response");
                    while let Some(event) = peer.client.next_event() {
                        match event.get() {
                            Event::Head {
                                stream_id: key,
                                head,
                                boundary,
                            } => {
                                assert_eq!(key.id(), id);
                                assert!(!opened);
                                done = *boundary == Boundary::End;
                                assert_eq!(done, code != Some("0"));
                                let fields = head.fields().iter().map(|f| (f.name, f.value));
                                if let Some(status) = status {
                                    let initial = [
                                        (b":status".as_slice(), b"200".as_slice()),
                                        (
                                            b"content-type".as_slice(),
                                            b"application/grpc+proto".as_slice(),
                                        ),
                                    ];
                                    assert!(
                                        fields
                                            .eq(initial.into_iter().chain(done.then_some(status)))
                                    );
                                } else {
                                    assert!(
                                        fields.eq([(b":status".as_slice(), b"415".as_slice())])
                                    );
                                }
                                opened = true;
                            }
                            Event::Data {
                                stream_id: key,
                                data,
                                boundary: Boundary::More,
                            } => {
                                assert_eq!(key.id(), id);
                                assert!(opened && !done && !data.is_empty());
                                for bytes in data.chunks() {
                                    body = body.strip_prefix(bytes).expect("framed protobuf");
                                }
                            }
                            Event::Trailers {
                                stream_id: key,
                                head,
                                boundary: Boundary::End,
                            } => {
                                assert_eq!(key.id(), id);
                                assert!(opened && !done && body.is_empty());
                                assert!(head.fields().iter().map(|f| (f.name, f.value)).eq(status));
                                done = true;
                            }
                            Event::PrefaceComplete
                            | Event::SettingsApplied
                            | Event::SettingsAck => {}
                            _ => panic!("unexpected gRPC event"),
                        }
                        event.discard();
                    }
                }
            }
        },
        |result| result.expect("gRPC server"),
    )
    .expect("empty response lifecycle");
}

#[test]
fn retries_headers() {
    use sark_grpc::protocol::response::Initial;
    use sark_h2::conn::{
        DataBlock,
        machine::{Connection, streams::Writer},
    };
    use sark_http::field::metadata::block::{Plan, Response};
    use std::{iter, ops::ControlFlow};

    let mut client = Connection::<Response>::try_new().expect("client");
    let mut server = Connection::<Plan>::with_config(config::Config {
        stream_capacity: 1,
        outbound_capacity: 68,
        ..config::Config::default()
    })
    .expect("one slot");
    let _ = client
        .ingress()
        .ingest(server.protocol().output().0)
        .expect("server settings");
    server.consume(usize::MAX);
    let _ = client
        .ingress()
        .controls(&mut iter::empty())
        .expect("preface");
    for code in [Code::Unimplemented, Code::Ok] {
        let fields = Peer::try_headers(b"/svc/M").expect("request");
        let id = client
            .egress()
            .request(fields, Boundary::End)
            .expect("reuse");
        let _ = server
            .ingress()
            .ingest(client.protocol().output().0)
            .expect("request headers");
        client.consume(usize::MAX);
        let _ = server
            .ingress()
            .controls(&mut iter::empty())
            .expect("settings");
        let request = server.next_event().expect("request");
        let key = match request.get() {
            Event::Head {
                stream_id: stream,
                boundary: Boundary::End,
                ..
            } => *stream,
            _ => panic!("request head"),
        };
        request.discard();
        server.consume(usize::MAX);

        for boundary in [Boundary::More, Boundary::End] {
            for byte in 0..4 {
                server.ping([byte; 8]).expect("fill output");
            }
            for expected in [
                ControlFlow::Break(DataBlock::Egress),
                ControlFlow::Continue(()),
            ] {
                let mut released = false;
                let out = server.egress();
                let (writer, result) = match boundary {
                    Boundary::More => {
                        Writer::headers(out, key, Initial(()), boundary, &mut released)
                    }
                    Boundary::End => Writer::headers(out, key, code, boundary, &mut released),
                }
                .expect("same key");
                writer.finish();
                assert_eq!(result.expect("publish"), expected);
                assert_eq!(released, expected.is_continue());
                if expected.is_break() {
                    server.consume(usize::MAX);
                }
            }
            let (left, right) = server.protocol().output();
            for bytes in [left, right].into_iter().filter(|part| !part.is_empty()) {
                let _ = client.ingress().ingest(bytes).expect("retry");
            }
            server.consume(usize::MAX);
            let _ = client
                .ingress()
                .controls(&mut iter::empty())
                .expect("response");
            let event = client.next_event().expect("one response block");
            match (boundary, event.get()) {
                (
                    Boundary::More,
                    Event::Head {
                        stream_id: stream,
                        boundary: Boundary::More,
                        ..
                    },
                ) => {
                    assert_eq!(stream.id(), id);
                }
                (
                    Boundary::End,
                    Event::Trailers {
                        stream_id: stream,
                        head,
                        boundary: Boundary::End,
                    },
                ) => {
                    assert_eq!(stream.id(), id);
                    assert_eq!(
                        Status::from_fields(head.fields()).expect("status").code(),
                        code
                    );
                }
                _ => panic!("unexpected response"),
            }
            event.discard();
            assert!(
                client
                    .ingress()
                    .resume()
                    .expect("single block")
                    .is_pending()
            );
        }
    }
}
