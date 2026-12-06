use common::protocol::Session;
use common::protocol::conn::Controls;
use sark_h2::{conn::event::Event, stream::Id};
use sark_http::field::metadata::block::{Plan, Response};
use sark_http::preface::CLIENT;
pub mod common;

use sark_h2::{
    conn::{Error, config, machine::Connection},
    frame,
    frame::{Ack, layout::Header, numbers::SettingId},
};

#[test]
fn server_starts_settings() {
    let conn = Connection::<Plan>::try_new().expect("server fixture");
    let out = conn.output().0;
    let h = Header::parse(out).expect("valid protocol fixture must be accepted");
    assert!((h.kind) == (frame::numbers::Type::Settings));
    assert!(h.flags.0 == 0);
}

#[test]
fn client_starts_frames() {
    let conn = Connection::<Response>::try_new().expect("client fixture");
    let out = conn.output().0;
    assert!(out.len() >= CLIENT.len());
    assert_eq!(&out[..CLIENT.len()], CLIENT);
    let after = &out[CLIENT.len()..];
    let h = Header::parse(after).expect("valid protocol fixture must be accepted");
    assert!((h.kind) == (frame::numbers::Type::Settings));
    assert!(h.flags.0 == 0);
}

#[test]
fn client_starts_event() {
    let mut conn = Connection::<Response>::try_new().expect("client fixture");
    let ev = Session::new(&mut conn)
        .try_event()
        .expect("decode input")
        .expect("valid protocol fixture must be accepted");
    assert!(matches!(ev, Event::PrefaceComplete));
}

#[test]
fn server_accepts_preface() {
    let mut conn = Connection::<Plan>::try_new().expect("server fixture");
    let _ = conn
        .ingress()
        .ingest(CLIENT)
        .expect("valid protocol fixture must be accepted");
    let ev = Session::new(&mut conn)
        .try_event()
        .expect("decode input")
        .expect("valid protocol fixture must be accepted");
    assert!(matches!(ev, Event::PrefaceComplete));
}

#[test]
fn server_rejects_preface() {
    for offset in [0, CLIENT.len() - 1] {
        let mut conn = Connection::<Plan>::try_new().expect("server fixture");
        let mut bad = CLIENT.to_vec();
        bad[offset] = b'X';
        let split = bad.len() - 1;
        let _ = conn
            .ingress()
            .ingest(&bad[..split])
            .expect("partial preface");
        assert!(conn.next_event().is_none());
        assert!(matches!(
            conn.ingress().ingest(&bad[split..]),
            Err(Error::BadPreface { offset: at, expected, actual: b'X' })
                if at == offset && expected == CLIENT[offset]
        ));
    }
}

#[test]
fn server_waits_for_preface() {
    let mut conn = Connection::<Plan>::try_new().expect("server fixture");
    let partial = &CLIENT[..23];
    let _ = conn
        .ingress()
        .ingest(partial)
        .expect("valid protocol fixture must be accepted");
    assert!(conn.next_event().is_none());
}

#[test]
fn server_joins_preface() {
    let mut conn = Connection::<Plan>::try_new().expect("server fixture");
    let _ = conn
        .ingress()
        .ingest(&CLIENT[..10])
        .expect("valid protocol fixture must be accepted");
    assert!(conn.next_event().is_none());
    let _ = conn
        .ingress()
        .ingest(&CLIENT[10..])
        .expect("valid protocol fixture must be accepted");
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::PrefaceComplete)
    ));
}

#[test]
fn server_blocks_early_ping() {
    let mut conn = Connection::<Plan>::try_new().expect("server fixture");
    conn.transfer().drain(usize::MAX);
    let _ = conn
        .ingress()
        .ingest(CLIENT)
        .expect("valid protocol fixture must be accepted");
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::PrefaceComplete)
    ));

    assert!(matches!(
        conn.ingress().ingest(&Controls::new(Ack::Required).try_ping([1; 8]).expect("ping fixture")),
        Err(Error::InitialSettings {
            kind: 6,
            ack: Ack::Required,
            stream,
        }) if stream == Id::new(0).expect("fixture domain")
    ));
}

#[test]
fn client_blocks_early_ping() {
    let mut conn = Connection::<Response>::try_new().expect("client fixture");
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::PrefaceComplete)
    ));
    conn.transfer().drain(usize::MAX);

    assert!(matches!(
        conn.ingress().ingest(&Controls::new(Ack::Required).try_ping([1; 8]).expect("ping fixture")),
        Err(Error::InitialSettings {
            kind: 6,
            ack: Ack::Required,
            stream,
        }) if stream == Id::new(0).expect("fixture domain")
    ));
}

#[test]
fn server_accepts_push_one() {
    let mut conn = Connection::<Plan>::try_new().expect("server fixture");
    conn.transfer().drain(usize::MAX);
    let mut preface = CLIENT.to_vec();
    preface.extend_from_slice(
        &Controls::new(Ack::Required)
            .try_settings(&[(SettingId::EnablePush as u16, 1)])
            .expect("protocol fixture"),
    );

    let _ = conn
        .ingress()
        .ingest(&preface)
        .expect("valid protocol fixture must be accepted");

    Session::new(&mut conn)
        .try_drain()
        .expect("parse initial settings");
    assert!((conn.status().peer().enable_push) == (config::Push::Enabled));
}

#[test]
fn client_push_starts_off() {
    let conn = Connection::<Response>::try_new().expect("client fixture");
    assert!((conn.status().peer().enable_push) == (config::Push::Disabled));
}

#[test]
fn rejects_initial_ack() {
    let mut conn = Connection::<Plan>::try_new().expect("server fixture");
    conn.transfer().drain(usize::MAX);
    let _ = conn
        .ingress()
        .ingest(CLIENT)
        .expect("valid protocol fixture must be accepted");
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::PrefaceComplete)
    ));

    assert!(matches!(
        conn.ingress().ingest(&Controls::new(Ack::Complete).try_settings(&[]).expect("protocol fixture")),
        Err(Error::InitialSettings {
            kind: 4,
            ack: Ack::Complete,
            stream,
        }) if stream == Id::new(0).expect("fixture domain")
    ));
}

#[test]
fn rejects_initial_unknown() {
    let mut conn = Connection::<Plan>::try_new().expect("server fixture");
    conn.transfer().drain(usize::MAX);
    let _ = conn
        .ingress()
        .ingest(CLIENT)
        .expect("valid protocol fixture must be accepted");
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::PrefaceComplete)
    ));

    let unknown = [0, 0, 0, 0x99, 0, 0, 0, 0, 0];
    assert!(matches!(
        conn.ingress().ingest(&unknown),
        Err(Error::ParseError(frame::numbers::ParseError::BadType(0x99)))
    ));
}

#[test]
fn joins_initial_settings() {
    let mut conn = Connection::<Plan>::try_new().expect("server fixture");
    conn.transfer().drain(usize::MAX);
    let settings = Controls::new(Ack::Required)
        .try_settings(&[])
        .expect("protocol fixture");
    let mut first = CLIENT.to_vec();
    first.extend_from_slice(&settings[..4]);
    let _ = conn
        .ingress()
        .ingest(&first)
        .expect("valid protocol fixture must be accepted");
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::PrefaceComplete)
    ));
    assert!(conn.next_event().is_none());

    let _ = conn
        .ingress()
        .ingest(&settings[4..])
        .expect("valid protocol fixture must be accepted");
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::SettingsApplied)
    ));
}

#[test]
fn parses_pipeline() {
    let mut conn = Connection::<Plan>::try_new().expect("server fixture");
    conn.transfer().drain(usize::MAX);

    let mut feed = Vec::new();
    feed.extend_from_slice(CLIENT);
    feed.extend_from_slice(
        &Controls::new(Ack::Required)
            .try_settings(&[])
            .expect("protocol fixture"),
    );
    feed.extend_from_slice(
        &Controls::new(Ack::Required)
            .try_ping([3u8; 8])
            .expect("ping fixture"),
    );
    let _ = conn
        .ingress()
        .ingest(&feed)
        .expect("valid protocol fixture must be accepted");

    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::PrefaceComplete)
    ));
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::SettingsApplied)
    ));
    assert!(
        matches!(Session::new(&mut conn).try_event().expect("decode input"), Some(Event::Ping { ack: Ack::Required, opaque }) if opaque == [3; 8])
    );
    assert!(
        Session::new(&mut conn)
            .try_event()
            .expect("decode input")
            .is_none()
    );
}

#[test]
fn preserves_initial_frame() {
    let mut conn = Connection::<Plan>::try_new().expect("server");
    let mut wire = CLIENT.to_vec();
    wire.extend_from_slice(
        &Controls::new(Ack::Required)
            .try_ping([0; 8])
            .expect("ping fixture"),
    );
    let _ = conn.ingress().ingest(&wire).expect("buffer initial frame");
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::PrefaceComplete)
    ));
    assert!(matches!(
        conn.ingress().resume(),
        Err(Error::InitialSettings { kind: 6, .. })
    ));
}
