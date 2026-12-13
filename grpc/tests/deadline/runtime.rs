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
use sark_grpc::{Code, message::Compression, server::config::Limits};
use sark_h2::{
    conn::{config, event::Event},
    frame::numbers::ErrorCode,
};

#[test]
fn expiry() {
    let pair = Pair::bind().expect("deadline listener");
    let defaults = Limits::default();
    let limits = Limits::try_new(1, defaults.bytes(), defaults.input(), defaults.output())
        .expect("one call");
    let settings = Settings::new(pair.addr(), limits);
    pair.check(
        move |context, listener| settings.try_serve(context, listener, ()),
        |address| {
            let mut peer = Peer::try_config(address, config::Config::default()).expect("peer");
            let path = b"/benchmark.BenchmarkService/GetSum";
            let sum = SumRequest { a: 1, b: 2 }.encode_to_vec();
            let mut body = Vec::new();
            body.try_frame(
                Compression::Plain,
                &SumRequest { a: 1, b: 0 }.encode_to_vec(),
            )
            .expect("unary request");
            for (timeout, end) in [
                (b"0n".as_slice(), Boundary::More),
                (b"50m", Boundary::More),
                (b"200m", Boundary::End),
            ] {
                let input = if end == Boundary::End {
                    peer.try_window(1).expect("one byte window");
                    body.as_slice()
                } else {
                    &body[..3]
                };
                let fields = Peer::try_deadline(path, timeout).expect("fields");
                let stream = peer
                    .client
                    .egress()
                    .request(fields.as_slice(), Boundary::More)
                    .expect("request");
                peer.try_send(stream, input, end).expect("unary input");
                let reply = Response::try_read(&mut peer, stream, None).expect("deadline terminal");
                assert_eq!(reply.trailers_only, timeout == b"0n");
                if end == Boundary::End {
                    assert_eq!(reply.body, [0]);
                    assert_eq!(reply.code, None);
                    assert_eq!(reply.reset, Some(ErrorCode::InternalError));
                    peer.try_window(64).expect("restore window");
                } else {
                    assert!(reply.body.is_empty());
                    assert_eq!(reply.code, Some(Code::DeadlineExceeded));
                    assert_eq!(reply.reset, None);
                    peer.try_send(stream, &[], Boundary::End)
                        .expect("finish expired upload");
                }
                let reply = Response::try_reuse(&mut peer, path, &[&sum]).expect("untimed reuse");
                assert_eq!(reply.code, Some(Code::Ok));
                let messages = reply.body.try_messages().expect("messages");
                assert_eq!(messages.len(), 1);
                assert_eq!(SumReply::decode(messages[0]).expect("sum").result, 3);
            }

            let request = StreamReq {
                a: 1,
                b: 2,
                count: 2,
            };
            body.clear();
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
                peer.try_send(key.id(), &body, Boundary::End)
                    .expect("complete input");
                let mut rest = &expected[..bytes];
                if let Some(end) = status {
                    let reply =
                        Response::try_read(&mut peer, key.id(), None).expect("stream terminal");
                    assert_eq!(reply.trailers_only, timeout == b"1s");
                    assert_eq!(reply.code, end.ok());
                    assert_eq!(reply.reset, end.err());
                    assert_eq!(reply.body, rest);
                    continue;
                }
                let mut head = false;
                while !head || !rest.is_empty() {
                    peer.try_flush().expect("request bytes");
                    peer.try_read().expect("response prefix");
                    while let Some(event) = peer.client.next_event() {
                        match event.get() {
                            Event::Head {
                                stream_id: id,
                                boundary,
                                ..
                            } => {
                                assert_eq!((*id, *boundary, head), (key, Boundary::More, false));
                                head = true;
                            }
                            Event::Data {
                                stream_id: id,
                                data,
                                boundary,
                            } => {
                                assert_eq!((*id, *boundary, head), (key, Boundary::More, true));
                                for part in data.chunks() {
                                    rest = rest.strip_prefix(part).expect("response prefix");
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
            }
        },
        |result| result.expect("gRPC server"),
    )
    .expect("deadline lifecycle");
}
