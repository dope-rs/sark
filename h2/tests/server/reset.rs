use crate::common::protocol::Session;
use o3::buffer::resident::bound;
use sark_core::http::field::metadata::block::Response;
use sark_h2::server::service;

use std::{cell::Cell, convert::Infallible, num::NonZero, slice, time::Duration};

use crate::common::{headers::Generated, recipe::Lexical, session};
use dope::manifold::network::listener::handler;
use dope_test::harness::{peer::Peer, server::Pair};
use o3::base::time::Positive;
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{event::Event, machine::Connection},
    frame::numbers::ErrorCode,
};

#[test]
fn reset_completes_drain() {
    Pair::bind()
        .expect("listener")
        .run(
            |source, listener| {
                let calls = Cell::new(0);
                let plan = Lexical::try_plan()
                    .expect("H2 plan")
                    .with_streams(NonZero::new(1).expect("one physical stream"))
                    .with_life(handler::Lifetime::graceful(
                        Positive::from_millis::<250>(),
                        Positive::from_secs::<10>(),
                    ));
                session::try_serve(
                    plan,
                    service::Route::<_, bound::Unbounded>::new(Lexical(&calls)),
                    source,
                    listener,
                )
                .expect("H2 resources");
                assert_eq!(calls.get(), 0);
                Ok::<_, Infallible>(())
            },
            |address| {
                let socket = Peer::at(address)
                    .try_read(Duration::from_secs(2))
                    .expect("connect H2 peer");
                let mut client = Connection::<Response>::try_new().expect("H2 client");
                let stream = client
                    .egress()
                    .request_key(Generated(b""), Boundary::More)
                    .expect("open request");
                let mut goaway = false;
                let mut input = [0; 4096];
                loop {
                    while client.protocol().queued() != 0 {
                        let bytes = client.protocol().output().0;
                        socket.write_all(bytes).expect("H2 output");
                        let sent = bytes.len();
                        client.consume(sent);
                    }
                    if goaway {
                        break;
                    }
                    let received = socket.read(&mut input).expect("GOAWAY before timeout");
                    assert_ne!(received, 0, "request remains live through GOAWAY");
                    let _ = client
                        .ingress()
                        .ingest(&input[..received])
                        .expect("H2 input");
                    while let Some(event) =
                        Session::new(&mut client).try_event().expect("decode input")
                    {
                        match event {
                            Event::GoAway {
                                last_stream_id: last,
                                error,
                                ..
                            } => {
                                assert_eq!(last, stream.id());
                                assert_eq!(error, ErrorCode::NoError);
                                goaway = true;
                            }
                            ref event => assert!(
                                matches!(
                                    event,
                                    Event::PrefaceComplete
                                        | Event::SettingsApplied
                                        | Event::SettingsAck
                                ),
                                "unexpected response to an open request",
                            ),
                        }
                    }
                }
                client.egress().cancel(stream, ErrorCode::Cancel);
                assert_eq!(client.state().streams().active_len(), 0);
                let reset = client.protocol().output().0;
                let (last, prefix) = reset.split_last().expect("pending reset");
                socket.write_all(prefix).expect("reset prefix");
                socket
                    .write_all(slice::from_ref(last))
                    .expect("finish final reset");
                assert_eq!(
                    socket.read(&mut [0; 1]).expect("EOF before drain timeout"),
                    0,
                );
            },
        )
        .expect("H2 drain scenario");
}
