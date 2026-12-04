use o3::buffer::storage::Shared;
use sark_http::field::metadata::section::rules;

use common::{
    hpack::{Fields, GET},
    protocol::{
        Session,
        conn::Controls,
        session::{Frame, Wire},
    },
};
use sark_h2::conn::event::Event;

use crate::common::headers;
pub mod common;

use sark_core::manifold::stream::Boundary;
use sark_h2::{
    ClientRole,
    conn::{
        Error, Protocol, config,
        config::{Config, Settings},
        machine::Connection,
    },
    frame,
    frame::{Ack, numbers::ErrorCode},
    stream,
    stream::Id,
};
use sark_http::field::metadata::map::record::Entry;

use crate::common::protocol::session::Authority;

#[test]
fn accepts_push_before_ack() {
    let mut local = Settings::DEFAULT;
    local.enable_push = config::Push::Disabled;
    let mut conn = Connection::<ClientRole, rules::RetainRaw, Shared, Authority>::with_config(
        config::Config {
            local_settings: local,
            recv_window_target: 65_535,
            ..Config::default()
        },
    )
    .expect("protocol scenario precondition");
    Session::new(&mut conn)
        .try_prime()
        .expect("protocol fixture");

    conn.streams()
        .headers()
        .request(headers::GET, Boundary::End)
        .expect("protocol scenario precondition");
    conn.transfer().drain(usize::MAX);
    let block = Fields::new(&[
        Entry::new(b":method", b"GET"),
        Entry::new(b":scheme", b"http"),
        Entry::new(b":path", b"/a"),
        Entry::new(b":authority", b"x"),
    ])
    .try_encode()
    .expect("protocol fixture");

    let _ = conn
        .ingress()
        .ingest(
            &Frame::new(1, &block)
                .try_push(2, frame::Block::End)
                .expect("protocol fixture"),
        )
        .expect("protocol scenario precondition");

    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::PushPromise { .. })
    ));
    assert!(matches!(
        conn
            .status()
            .streams()
            .get(Id::new(2).expect("fixture domain")),
        Some((_, value)) if value.state() == stream::State::ReservedRemote
    ));
}

#[test]
fn rejects_push_after_ack() {
    let mut local = Settings::DEFAULT;
    local.enable_push = config::Push::Disabled;
    let mut conn = Connection::<ClientRole>::with_config(Config {
        local_settings: local,
        recv_window_target: 65_535,
        ..Config::default()
    })
    .expect("protocol scenario precondition");
    Session::new(&mut conn)
        .try_prime()
        .expect("protocol fixture");
    let _ = conn
        .ingress()
        .ingest(
            &Controls::new(Ack::Complete)
                .try_settings(&[])
                .expect("protocol fixture"),
        )
        .expect("protocol scenario precondition");
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::SettingsAck)
    ));

    conn.streams()
        .headers()
        .request(headers::GET, Boundary::End)
        .expect("protocol scenario precondition");
    conn.transfer().drain(usize::MAX);
    let block = Fields::new(&[
        Entry::new(b":method", b"GET"),
        Entry::new(b":scheme", b"http"),
        Entry::new(b":path", b"/a"),
        Entry::new(b":authority", b"x"),
    ])
    .try_encode()
    .expect("protocol fixture");

    assert!(matches!(
        conn.ingress().ingest(
            &Frame::new(1, &block)
                .try_push(2, frame::Block::End)
                .expect("protocol fixture")
        ),
        Err(Error::Protocol(Protocol::Push(
            sark_h2::conn::Push::Disabled
        )))
    ));
    assert!(
        conn.status()
            .streams()
            .get(Id::new(2).expect("fixture domain"))
            .is_none()
    );
    assert!(conn.next().is_none());
}

#[test]
fn push_respects_capacity() {
    let mut conn = Connection::<ClientRole, rules::RetainRaw, Shared, Authority>::with_config(
        config::Config {
            local_settings: Settings::DEFAULT,
            recv_window_target: 65_535,
            stream_capacity: 2,
            ..Config::default()
        },
    )
    .expect("protocol scenario precondition");
    Session::new(&mut conn)
        .try_prime()
        .expect("protocol fixture");
    conn.streams()
        .headers()
        .request(headers::GET, Boundary::End)
        .expect("protocol scenario precondition");
    conn.transfer().drain(usize::MAX);

    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    let _ = conn
        .ingress()
        .ingest(
            &Frame::new(1, &block[..1])
                .try_push(2, frame::Block::More)
                .expect("protocol fixture"),
        )
        .expect("protocol scenario precondition");
    let _ = conn
        .ingress()
        .ingest(
            &Frame::new(1, &block[1..])
                .try_continue(frame::Block::End)
                .expect("protocol fixture"),
        )
        .expect("protocol scenario precondition");
    assert!(matches!(
        conn
            .status()
            .streams()
            .get(Id::new(2).expect("fixture domain")),
        Some((_, value)) if value.state() == stream::State::ReservedRemote
    ));

    Session::new(&mut conn).try_drain().expect("drain input");
    let _ = conn
        .ingress()
        .ingest(
            &Frame::new(1, &block)
                .try_push(4, frame::Block::End)
                .expect("protocol fixture"),
        )
        .expect("protocol scenario precondition");
    assert!(
        (Wire::new(conn.output().0)
            .try_reset()
            .expect("protocol fixture"))
            == (Some((
                Id::new(4).expect("fixture domain"),
                ErrorCode::RefusedStream
            )))
    );
    assert!(
        !conn
            .status()
            .streams()
            .get(Id::new(4).expect("fixture domain"))
            .is_some()
    );
}

#[test]
fn all_push_hpack_splits() {
    let block = Fields::new(&[
        Entry::new(b":method", b"GET"),
        Entry::new(b":scheme", b"http"),
        Entry::new(b":path", b"/promised"),
        Entry::new(b":authority", b"example.com"),
    ])
    .try_encode()
    .expect("protocol fixture");

    for split in 0..=block.len() {
        let mut conn = Session::<ClientRole, Authority>::try_connect().expect("protocol fixture");
        Session::new(&mut conn)
            .try_start()
            .expect("protocol scenario precondition");

        let _ = conn
            .ingress()
            .ingest(
                &Frame::new(1, &block[..split])
                    .try_push(2, frame::Block::More)
                    .expect("protocol fixture"),
            )
            .expect("protocol scenario precondition");
        assert!(conn.next().is_none());
        let _ = conn
            .ingress()
            .ingest(
                &Frame::new(1, &block[split..])
                    .try_continue(frame::Block::End)
                    .expect("protocol fixture"),
            )
            .expect("protocol scenario precondition");

        let (pushed, headers) = match Session::new(&mut conn)
            .try_event()
            .expect("decode input")
            .expect("each HPACK boundary must emit PushPromise")
        {
            Event::PushPromise {
                promised_stream_id: pushed,
                head,
                ..
            } => Some((pushed, head.into_parts().0)),
            _ => None,
        }
        .expect("each HPACK boundary must emit PushPromise");
        assert!((pushed) == (Id::new(2).expect("fixture domain")));
        assert!(
            headers
                .iter()
                .any(|field| { field.name == b":path" && field.value == b"/promised" })
        );
    }
}
