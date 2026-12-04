pub mod common;

use common::{
    codec::Bytes,
    grpc::{
        call::egress::reply::Reply,
        session::{StreamReq, SumReply, SumRequest},
        settings::Settings,
        wire::Peer,
    },
};
use std::ops::ControlFlow;

use dope::manifold::network::listener::handler::failures;
use dope_test::harness::server::Pair;
use o3::alloc;
use prost::Message as _;
use sark_core::manifold::stream::Boundary;
use sark_grpc::{
    Code,
    message::Compression,
    server::{
        Bank,
        config::{Input, Limits},
    },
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
    pair.run(
        move |context, listener| {
            let bank = Bank::try_new(settings.connections.count(), settings.limits)?;
            let retired = settings
                .try_serve(&bank, context, listener, failures::Close, |native| {
                    assert!(matches!(&native, Ok(Ok(Ok(Ok(()))))), "{native:?}");
                })
                .expect("server");
            assert!(retired.is_empty(), "unexpected retirement: {retired:?}");
            Ok::<_, alloc::Error>(())
        },
        |address| {
            let mut peer = Peer::try_config(address, config::Config::default()).expect("peer");
            let pending = peer
                .client
                .streams()
                .headers()
                .request_key(
                    Peer::try_headers(b"/benchmark.BenchmarkService/GetSum").expect("headers"),
                    Boundary::More,
                )
                .expect("first lane");
            peer.client
                .control()
                .ping(*b"admitted")
                .expect("admission fence");
            peer.try_flush().expect("request headers");
            'admitted: loop {
                peer.try_read().expect("admission response");
                while let Some(event) = peer.client.next() {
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
            Bytes::try_frame(Compression::Plain, &sum, &mut partial).expect("first message");
            partial.extend_from_slice(&[0, 0]);
            assert!(matches!(
                peer.client.streams().try_send(pending.id(), &partial, Boundary::More)
                    .expect("partial buffered request"),
                ControlFlow::Continue(count) if count == partial.len()
            ));
            peer.try_flush().expect("partial request bytes");

            let reply = Reply::try_reuse(
                &mut peer,
                b"/benchmark.BenchmarkService/GetSum",
                &[&sum],
                true,
            )
            .expect("second lane");
            assert_eq!(reply.status().expect("status").code(), Code::Ok);
            assert_eq!(reply.messages, [SumReply { result: 3 }.encode_to_vec()]);
            peer.client
                .streams()
                .try_cancel(pending, ErrorCode::Cancel)
                .expect("cancel buffered and partial input");

            let stream = StreamReq {
                a: 2,
                b: 3,
                count: 2,
            }
            .encode_to_vec();
            let reply = Reply::try_reuse(
                &mut peer,
                b"/benchmark.BenchmarkService/StreamSum",
                &[&stream],
                true,
            )
            .expect("same connection reuse");
            assert_eq!(reply.status().expect("status").code(), Code::Ok);
            assert_eq!(
                reply.messages,
                [
                    SumReply { result: 5 }.encode_to_vec(),
                    SumReply { result: 6 }.encode_to_vec(),
                ]
            );

            for (messages, code) in [
                (&[][..], Code::InvalidArgument),
                (&[sum.as_slice(), sum.as_slice()][..], Code::InvalidArgument),
                (
                    &[sum.as_slice(), sum.as_slice(), sum.as_slice()][..],
                    Code::ResourceExhausted,
                ),
                (&[b"\x08\x80".as_slice()][..], Code::Internal),
            ] {
                let reply = Reply::try_reuse(
                    &mut peer,
                    b"/benchmark.BenchmarkService/GetSum",
                    messages,
                    true,
                )
                .expect("typed input failure");
                assert_eq!(reply.status().expect("status").code(), code);
                assert!(reply.messages.is_empty());
            }
            let reply = Reply::try_reuse(
                &mut peer,
                b"/benchmark.BenchmarkService/GetSum",
                &[&sum],
                true,
            )
            .expect("reclaimed input lanes");
            assert_eq!(reply.status().expect("status").code(), Code::Ok);
            assert_eq!(reply.messages, [SumReply { result: 3 }.encode_to_vec()]);
        },
    )
    .expect("buffered lane lifecycle");
}
