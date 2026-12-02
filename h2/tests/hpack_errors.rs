pub mod common;

use common::protocol::{self, Session, conn::Controls, session::Frame};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    ServerRole,
    conn::{
        Error,
        config::{Config, Settings},
        event::Event,
        machine::Connection,
    },
    frame::{Ack, Block},
};
use sark_http::field::metadata::hpack::decode;

#[test]
fn bad_index_zero() {
    let mut conn = protocol::try_connection::<ServerRole>().expect("connection");
    let frame = Frame::new(1, &[0x80])
        .try_headers(Boundary::End, Block::End)
        .expect("HEADERS");
    assert!(matches!(
        conn.ingress().ingest(&frame),
        Err(Error::Hpack(decode::Error::BadIndex))
    ));
    assert!(conn.ingress().poll_event().is_none());
}

#[test]
fn rejects_large_update() {
    let mut conn = Connection::<ServerRole>::with_config(Config {
        local_settings: Settings {
            header_table_size: 256,
            ..Settings::DEFAULT
        },
        ..Config::default()
    })
    .expect("connection");
    Session::new(&mut conn).try_prime().expect("preface");
    let ack = Controls::new(Ack::Complete).try_settings(&[]).expect("ACK");
    conn.ingress().ingest(&ack).expect("acknowledgement");
    assert!(matches!(
        conn.ingress().poll_event(),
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
    assert!(conn.ingress().poll_event().is_none());
}

#[test]
fn rejects_truncated_string() {
    let mut conn = protocol::try_connection::<ServerRole>().expect("connection");
    let bytes = &[0x40, 0x0a, b'c', b'u', b's', b't', b'o', b'm'];
    let frame = Frame::new(1, bytes)
        .try_headers(Boundary::End, Block::End)
        .expect("HEADERS");
    assert!(matches!(
        conn.ingress().ingest(&frame),
        Err(Error::Hpack(decode::Error::NeedMore))
    ));
    assert!(conn.ingress().poll_event().is_none());
}

#[test]
fn rejects_integer_overflow() {
    let mut conn = protocol::try_connection::<ServerRole>().expect("connection");
    let mut bytes = vec![0xff; 13];
    bytes.push(0x7f);
    let frame = Frame::new(1, &bytes)
        .try_headers(Boundary::End, Block::End)
        .expect("HEADERS");
    assert!(matches!(
        conn.ingress().ingest(&frame),
        Err(Error::Hpack(decode::Error::BadInteger(_)))
    ));
    assert!(conn.ingress().poll_event().is_none());
}
