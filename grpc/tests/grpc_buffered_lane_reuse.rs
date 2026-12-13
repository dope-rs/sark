pub mod common;

use common::{
    codec::Frames as _,
    grpc::{
        session::{StreamReq, SumReply, SumRequest},
        settings::Settings,
        wire::{Peer, deadline::Response},
    },
};
use std::ops::ControlFlow;

use dope_test::harness::server::Pair;
use prost::Message as _;
use sark_core::manifold::stream::Boundary;
use sark_grpc::{
    Code,
    message::Compression,
    server::config::{Input, Limits},
};
use sark_h2::{
    conn::{config, event::Event},
    frame::{Ack, numbers::ErrorCode},
};

#[test]
fn cancel_and_reuse() {
    let pair = Pair::bind().expect("buffered server");
    let limits = Limits::default()
        .try_calls(2)
        .expect("two call lanes")
        .with_input(Input::try_new(2, 16, 1024, 2048).expect("two buffered messages"));
    let settings = Settings::new(pair.addr(), limits);
    pair.check(
        move |context, listener| settings.try_serve(context, listener, ()),
        |address| {
            let mut peer = Peer::try_config(address, config::Config::default()).expect("peer");
            let path = b"/benchmark.BenchmarkService/GetSum";
            let pending = peer
                .client
                .egress()
                .request_key(Peer::try_headers(path).expect("headers"), Boundary::More)
                .expect("first lane");
            peer.client.ping(*b"admitted").expect("admission fence");
            peer.try_flush().expect("request headers");
            'admitted: loop {
                peer.try_read().expect("admission response");
                while let Some(event) = peer.client.next_event() {
                    let admitted = matches!(event.get(),
                        Event::Ping { ack: Ack::Complete, opaque } if *opaque == *b"admitted");
                    event.discard();
                    if admitted {
                        break 'admitted;
                    }
                }
            }

            let sum = SumRequest { a: 1, b: 2 }.encode_to_vec();
            let mut partial = Vec::new();
            partial
                .try_frame(Compression::Plain, &sum)
                .expect("first message");
            partial.extend_from_slice(&[0, 0]);
            assert!(matches!(
                peer.client.egress().try_send(pending.id(), &partial, Boundary::More)
                    .expect("partial buffered request"),
                ControlFlow::Continue(count) if count == partial.len()
            ));
            peer.try_flush().expect("partial request bytes");

            let reply = Response::try_reuse(&mut peer, path, &[&sum]).expect("second lane");
            assert_eq!(reply.code, Some(Code::Ok));
            assert_eq!(
                reply.body.try_messages().expect("sum"),
                [SumReply { result: 3 }.encode_to_vec()]
            );
            peer.client
                .egress()
                .try_cancel(pending, ErrorCode::Cancel)
                .expect("cancel buffered and partial input");

            let stream = StreamReq {
                a: 2,
                b: 3,
                count: 2,
            }
            .encode_to_vec();
            let reply = Response::try_reuse(
                &mut peer,
                b"/benchmark.BenchmarkService/StreamSum",
                &[&stream],
            )
            .expect("same connection reuse");
            assert_eq!(reply.code, Some(Code::Ok));
            assert_eq!(
                reply.body.try_messages().expect("stream"),
                [5, 6].map(|result| SumReply { result }.encode_to_vec())
            );

            let input = sum.as_slice();
            for (messages, code) in [
                (&[][..], Code::InvalidArgument),
                (&[input; 2][..], Code::InvalidArgument),
                (&[input; 3][..], Code::ResourceExhausted),
                (&[b"\x08\x80".as_slice()][..], Code::Internal),
                (&[input][..], Code::Ok),
            ] {
                let reply =
                    Response::try_reuse(&mut peer, path, messages).expect("reuse input lanes");
                assert_eq!(reply.code, Some(code));
                if code == Code::Ok {
                    assert_eq!(
                        reply.body.try_messages().expect("sum"),
                        [SumReply { result: 3 }.encode_to_vec()]
                    );
                } else {
                    assert!(reply.body.is_empty());
                }
            }
        },
        |result| result.expect("gRPC server"),
    )
    .expect("buffered lane lifecycle");
}
