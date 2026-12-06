pub mod common;

use common::protocol::Session;
use sark_core::manifold::client::io::Output;
use sark_h2::{
    conn::{config::Config, event::Event, machine::Connection},
    frame::{Ack, payload::Ping},
};
use sark_http::field::metadata::block::{Plan, Response};

#[test]
fn outbound_wrap_has_slices() {
    let mut conn = Connection::<Plan>::with_config(Config {
        outbound_capacity: 64,
        ..Config::default()
    })
    .expect("construct the wrapping output ring");
    conn.consume(usize::MAX);
    conn.ping([1; 8]).expect("queue ping one");
    conn.ping([2; 8]).expect("queue ping two");
    conn.ping([3; 8]).expect("queue ping three");
    conn.consume(40);
    conn.ping([4; 8]).expect("queue ping four");
    conn.ping([5; 8]).expect("queue ping five");
    conn.ping([6; 8])
        .expect("cross the physical terminal reserve");

    let (first, second) = conn.protocol().output();
    assert!(!first.is_empty());
    assert!(!second.is_empty());
    let expected = [first, second].concat();
    let mut actual = [0; 64];
    assert!(matches!(conn.take_write(&mut actual), Ok(Output::Buffered(n)) if n == expected.len()));
    assert_eq!(&actual[..expected.len()], expected);
    assert!(conn.protocol().output().0.is_empty());
}

#[test]
fn inbound_wrap_parses() {
    let client = Connection::<Response>::try_new().expect("construct the frame source client");
    let mut server = Connection::<Plan>::with_config(Config {
        inbound_capacity: 64,
        ..Config::default()
    })
    .expect("construct the wrapping ingress ring");
    for chunk in client.protocol().output().0.chunks(32) {
        let _ = server
            .ingress()
            .ingest(chunk)
            .expect("ingest one handshake chunk");
    }
    Session::new(&mut server).try_drain().expect("drain input");

    let mut frames = Vec::new();
    for byte in 1..=4 {
        Ping {
            ack: Ack::Required,
            opaque: [byte; 8],
        }
        .encode(&mut frames)
        .expect("frame allocation");
    }
    let _ = server
        .ingress()
        .ingest(&frames[..52])
        .expect("ingest frames through the ring tail");
    let _ = server
        .ingress()
        .ingest(&frames[52..])
        .expect("ingest frames through the wrapped ring head");

    let mut seen = Vec::new();
    while let Some(event) = Session::new(&mut server).try_event().expect("decode input") {
        if let Event::Ping { opaque, .. } = event {
            seen.push(opaque[0]);
        }
    }
    assert_eq!(seen, [1, 2, 3, 4]);
}
