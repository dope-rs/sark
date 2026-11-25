pub mod common;

use common::codec::Bytes;
use sark_grpc::{client::{config::Limits, session::Session}, metadata::Metadata, protocol::section};
use sark_h2::{
    ServerRole, client,
    conn::{config::{Config, Settings}, machine::Connection},
    frame::{layout::Header, numbers::{Increment, Type}, payload::{Payload, WindowUpdate}},
    stream::Id,
};
use sark_core::manifold::client::io::Output;

#[test]
fn preserves_partial_writes() {
    for first in [1, 6] {
        for raw in [false, true] {
            let server = Connection::<ServerRole>::with_config(Config {
                local_settings: Settings { initial_window_size: first, ..Settings::DEFAULT },
                ..Config::default()
            }).expect("peer window");
            let plan = client::Plan::<section::Plan>::new(Limits::default().calls()).expect("H2 plan");
            Session::with(plan, |mut client| {
                client.drain(usize::MAX).expect("client preface");
                client.ingest(server.output().first()).expect("peer SETTINGS");
                client.drain(usize::MAX).expect("SETTINGS acknowledgement");
                let owners = client.owner_cap();
                let call = if raw {
                    client.start_raw(b"/svc/Call", None, &Metadata::new(), b"xy").expect("borrowed request")
                } else {
                    client.try_start(b"/svc/Call", None, &Metadata::new(), &mut Bytes, &b"xy".to_vec())
                        .into_result().expect("encoded request")
                };
                let mut received = Vec::new();
                for expected in [first as usize, 7] {
                    let mut wire = Vec::new();
                    let mut prefix = [0; 64 * 1024];
                    loop {
                        let (output, driven) = client.take_write(&mut prefix).expect("H2 output");
                        driven.expect("bounded call progress");
                        match output {
                            Output::Buffered(0) => break,
                            Output::Buffered(len) => wire.extend_from_slice(&prefix[..len]),
                            Output::Split { prefix_len, body } => {
                                wire.extend_from_slice(&prefix[..prefix_len]);
                                wire.extend_from_slice(body.as_slice());
                            }
                        }
                    }
                    let mut offset = 0;
                    while offset < wire.len() {
                        let header = Header::parse(&wire[offset..]).expect("complete H2 header");
                        let start = offset + 9;
                        offset = start + header.length.into_usize();
                        if header.kind == Type::Data {
                            received.extend_from_slice(&wire[start..offset]);
                        }
                    }
                    assert_eq!(received.len(), expected);
                    if expected != 7 {
                        assert_eq!(client.owner_cap(), owners - 1);
                        let mut update = Vec::new();
                        Payload::WindowUpdate(WindowUpdate {
                            stream_id: Id::FIRST_CLIENT,
                            increment: Increment::new(7 - first).expect("remaining payload"),
                        }).encode(&mut update).expect("window update");
                        client.ingest(&update).expect("resume the same pending request");
                    }
                }
                assert_eq!(received, b"\0\0\0\0\x02xy");
                assert_eq!(client.owner_cap(), owners);
                client.cancel_unary(call);
            }).expect("client session");
        }
    }
}
