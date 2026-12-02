pub mod common;

use common::{
    codec::Bytes,
    grpc::{
        call::egress::{capacity::try_window, reply::Reply},
        session::{SumReply, SumRequest},
        settings::{Error as ServeError, Settings},
        wire::{Peer, deadline},
    },
};
use dope_test::harness::server::Pair;
use prost::Message as _;
use sark_core::manifold::stream::Boundary;
use sark_grpc::{
    Code,
    message::Compression,
    server::{Bank, config::Limits},
};
use sark_h2::{
    conn::{DataOutcome, config},
    frame::numbers::ErrorCode,
};

#[test]
fn expiry() {
    for (timeout, partial_output) in [(b"0n".as_slice(), false), (b"50m", false), (b"200m", true)] {
        let pair = Pair::bind().expect("deadline listener");
        let settings = Settings::new(
            pair.addr(),
            Limits::default().try_calls(1).expect("one call"),
        );
        pair.run(
            move |context, listener| {
                let bank = Bank::try_new(settings.connections.count(), settings.limits)
                    .map_err(ServeError::Bank)?;
                let retired = settings
                    .try_serve_on(&bank, context, listener)
                    .expect("server resources");
                assert!(retired.is_empty(), "deadline cleanup: {retired:?}");
                Ok::<_, ServeError>(())
            },
            move |address| {
                let mut peer = Peer::try_config(address, config::Config::default()).expect("peer");
                if partial_output {
                    peer.try_flush().expect("client settings");
                    try_window(&mut peer.socket, 1).expect("one byte window");
                }
                let fields =
                    deadline::try_fields(b"/benchmark.BenchmarkService/GetSum", Some(timeout))
                        .expect("fields");
                let stream = peer
                    .client
                    .streams()
                    .headers()
                    .request(&fields, Boundary::More)
                    .expect("request");
                if partial_output {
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
                    assert!(matches!(sent, DataOutcome::Sent(n) if n.get() == body.len()));
                } else {
                    let sent = peer
                        .client
                        .streams()
                        .try_send(stream, &[0; 3], Boundary::More)
                        .expect("partial prefix");
                    assert!(matches!(sent, DataOutcome::Sent(n) if n.get() == 3));
                }
                let replies =
                    deadline::try_replies(&mut peer, &[stream]).expect("deadline terminal");
                if partial_output {
                    assert_eq!(replies[0].body.len(), 1);
                    assert_eq!(replies[0].code, None);
                    assert_eq!(replies[0].reset, Some(ErrorCode::InternalError));
                    try_window(&mut peer.socket, 64).expect("restore window");
                } else {
                    assert!(replies[0].body.is_empty());
                    assert_eq!(replies[0].code, Some(Code::DeadlineExceeded));
                    assert_eq!(replies[0].reset, None);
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
