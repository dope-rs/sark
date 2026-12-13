pub mod common;

use common::protocol::{Session, conn::Controls, session::Frame};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        Error,
        config::{Config, Settings},
        event::Event,
        machine::Connection,
    },
    frame::{Ack, Block},
};
use sark_http::field::metadata::block::Plan;
use sark_http::field::metadata::hpack::decode;

#[test]
fn malformed_blocks() {
    let mut large = [0xff; 14];
    large[13] = 0x7f;
    for wire in [
        b"\x80".as_slice(),
        &large,
        b"\x40\x0acustom",
        b"\xff",
        b"\x40",
        b"\x40\x03a",
        b"\x40\x01a",
        b"\x40\x01a\x03b",
        b"\x40\x01a\x81",
    ] {
        let mut conn = Session::<Plan>::try_connect().expect("connection");
        let frame = Frame::new(1, wire)
            .try_headers(Boundary::End, Block::End)
            .expect("headers");
        let Err(Error::Hpack(error)) = conn.ingress().ingest(&frame) else {
            panic!("hpack");
        };
        match wire {
            b"\x80" => assert_eq!(error, decode::Error::BadIndex),
            _ if wire == large => std::assert_matches!(error, decode::Error::BadInteger(_)),
            _ => assert_eq!(error, decode::Error::NeedMore),
        }
        assert!(conn.next_event().is_none());
    }
}

#[test]
fn rejects_large_update() {
    let mut conn = Connection::<Plan>::with_config(Config {
        local_settings: Settings {
            header_table_size: 256,
            ..Settings::DEFAULT
        },
        ..Config::default()
    })
    .expect("connection");
    Session::new(&mut conn).try_prime().expect("preface");
    let ack = Controls::new(Ack::Complete).try_settings(&[]).expect("ACK");
    let _ = conn.ingress().ingest(&ack).expect("acknowledgement");
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::SettingsAck)
    ));
    let frame = Frame::new(1, &[0x3f, 0xe1, 0x1f])
        .try_headers(Boundary::End, Block::End)
        .expect("HEADERS");
    assert!(matches!(
        conn.ingress().ingest(&frame),
        Err(Error::Hpack(decode::Error::Resize {
            actual: 4096,
            limit: 256
        }))
    ));
    assert!(conn.next_event().is_none());
}
