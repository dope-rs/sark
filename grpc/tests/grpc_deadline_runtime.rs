pub mod common;

use std::ops::ControlFlow;

use common::{
    codec::Bytes,
    grpc::{
        call::egress::{capacity::try_window, reply::Reply},
        session::{SumReply, SumRequest},
        settings::Settings,
        wire::{Peer, deadline::Response},
    },
};
use dope::manifold::network::listener::handler::failures;
use dope_test::harness::server::Pair;
use o3::alloc;
use prost::Message as _;
use sark_core::manifold::stream::Boundary;
use sark_grpc::{
    Code,
    message::Compression,
    server::{Bank, config::Limits},
};
use sark_h2::{conn::config, frame::numbers::ErrorCode};

#[test]
fn expiry() {
    for (timeout, partial) in [(b"0n".as_slice(), false), (b"50m", false), (b"200m", true)] {
        let pair = Pair::bind().expect("deadline listener");
        let settings = Settings::new(
            pair.addr(),
            Limits::default().try_calls(1).expect("one call"),
        );
        pair.run(
            move |context, listener| {
                let bank = Bank::try_new(settings.connections.count(), settings.limits)?;
                let retired = settings
                    .try_serve(&bank, context, listener, failures::Close, |native| {
                        assert!(matches!(&native, Ok(Ok(Ok(Ok(()))))), "{native:?}");
                    })
                    .expect("server resources");
                assert!(retired.is_empty(), "deadline cleanup: {retired:?}");
                Ok::<_, alloc::Error>(())
            },
            move |address| {
                let mut peer = Peer::try_config(address, config::Config::default()).expect("peer");
                if partial {
                    peer.try_flush().expect("client settings");
                    try_window(&mut peer.socket, 1).expect("one byte window");
                }
                let fields = Peer::try_deadline(b"/benchmark.BenchmarkService/GetSum", timeout)
                    .expect("fields");
                let stream = peer
                    .client
                    .streams()
                    .headers()
                    .request(&fields, Boundary::More)
                    .expect("request");
                if partial {
                    let mut body = Vec::new();
                    Bytes::try_frame(
                        Compression::Plain,
                        &SumRequest { a: 1, b: 0 }.encode_to_vec(),
                        &mut body,
                    )
                    .expect("frame");
                    let sent = peer
                        .client
                        .streams()
                        .try_send(stream, &body, Boundary::End)
                        .expect("complete input");
                    assert_eq!(sent, ControlFlow::Continue(body.len()));
                } else {
                    let sent = peer
                        .client
                        .streams()
                        .try_send(stream, &[0; 3], Boundary::More)
                        .expect("partial prefix");
                    assert_eq!(sent, ControlFlow::Continue(3));
                }
                let reply = Response::try_read(&mut peer, stream).expect("deadline terminal");
                if partial {
                    assert_eq!(reply.body.len(), 1);
                    assert_eq!(reply.code, None);
                    assert_eq!(reply.reset, Some(ErrorCode::InternalError));
                    try_window(&mut peer.socket, 64).expect("restore window");
                } else {
                    assert!(reply.body.is_empty());
                    assert_eq!(reply.code, Some(Code::DeadlineExceeded));
                    assert_eq!(reply.reset, None);
                    let end = peer
                        .client
                        .streams()
                        .try_send(stream, &[], Boundary::End)
                        .expect("finish expired upload");
                    assert_eq!(end, ControlFlow::Continue(0));
                }
                let body = SumRequest { a: 1, b: 2 }.encode_to_vec();
                let reply = Reply::try_reuse(
                    &mut peer,
                    b"/benchmark.BenchmarkService/GetSum",
                    &[&body],
                    true,
                )
                .expect("untimed reuse");
                assert_eq!(reply.status().expect("status").code(), Code::Ok);
                assert_eq!(
                    SumReply::decode(reply.messages[0].as_slice())
                        .expect("sum")
                        .result,
                    3
                );
            },
        )
        .expect("deadline lifecycle");
    }
}
