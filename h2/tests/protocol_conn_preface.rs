use common::protocol::{Session, conn::Controls, preface::Preface};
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
fn starting_frames() {
    let server = Connection::<Plan>::try_new().expect("server");
    let mut client = Connection::<Response>::try_new().expect("client");
    assert!(client.state().peer().enable_push == config::Push::Disabled);
    let after = client
        .protocol()
        .output()
        .0
        .strip_prefix(CLIENT)
        .expect("preface");
    for wire in [server.protocol().output().0, after] {
        let head = Header::parse(wire).expect("header");
        assert_eq!(
            (head.kind, head.flags.0),
            (frame::numbers::Type::Settings, 0)
        );
    }
    assert!(matches!(
        Session::new(&mut client).try_event(),
        Ok(Some(Event::PrefaceComplete))
    ));
}

#[test]
fn accepts_preface() {
    for split in [0, 10, 23] {
        let mut conn = Connection::<Plan>::try_new().expect("server");
        if split != 0 {
            let _ = conn.ingress().ingest(&CLIENT[..split]).expect("partial");
            assert!(conn.next_event().is_none());
        }
        let _ = conn.ingress().ingest(&CLIENT[split..]).expect("preface");
        assert!(matches!(
            Session::new(&mut conn).try_event(),
            Ok(Some(Event::PrefaceComplete))
        ));
    }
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
fn requires_settings() {
    let mut server = Preface::try_start().expect("server preface");
    let mut client = Connection::<Response>::try_new().expect("client");
    assert!(matches!(
        Session::new(&mut client).try_event(),
        Ok(Some(Event::PrefaceComplete))
    ));
    client.consume(usize::MAX);
    let ping = Controls::new(Ack::Required).try_ping([1; 8]).expect("ping");
    let ack = Controls::new(Ack::Complete).try_settings(&[]).expect("ack");
    for (error, kind, ack) in [
        (server.ingress().ingest(&ping).err(), 6, Ack::Required),
        (client.ingress().ingest(&ping).err(), 6, Ack::Required),
        (
            Preface::try_start()
                .expect("preface")
                .ingress()
                .ingest(&ack)
                .err(),
            4,
            Ack::Complete,
        ),
    ] {
        assert_eq!(
            error,
            Some(Error::InitialSettings {
                kind,
                ack,
                stream: Id::CONNECTION
            })
        );
    }
}

#[test]
fn server_accepts_push_one() {
    let mut conn = Connection::<Plan>::try_new().expect("server fixture");
    conn.consume(usize::MAX);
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
    assert!((conn.state().peer().enable_push) == (config::Push::Enabled));
}

#[test]
fn rejects_initial_unknown() {
    let mut conn = Preface::try_start().expect("server preface");

    let unknown = [0, 0, 0, 0x99, 0, 0, 0, 0, 0];
    assert!(matches!(
        conn.ingress().ingest(&unknown),
        Err(Error::ParseError(frame::numbers::ParseError::BadType(0x99)))
    ));
}

#[test]
fn settings_progress() {
    let settings = Controls::new(Ack::Required)
        .try_settings(&[])
        .expect("settings");
    for split in [true, false] {
        let mut conn = Connection::<Plan>::try_new().expect("server");
        conn.consume(usize::MAX);
        let mut feed = CLIENT.to_vec();
        if split {
            feed.extend_from_slice(&settings[..4]);
        } else {
            feed.extend_from_slice(&settings);
            feed.extend_from_slice(&Controls::new(Ack::Required).try_ping([3; 8]).expect("ping"));
        }
        let _ = conn.ingress().ingest(&feed).expect("pipeline");
        assert!(matches!(
            Session::new(&mut conn).try_event(),
            Ok(Some(Event::PrefaceComplete))
        ));
        if split {
            assert!(conn.next_event().is_none());
            let _ = conn
                .ingress()
                .ingest(&settings[4..])
                .expect("settings tail");
        }
        assert!(matches!(
            Session::new(&mut conn).try_event(),
            Ok(Some(Event::SettingsApplied))
        ));
        if !split {
            assert!(matches!(Session::new(&mut conn).try_event(),
                Ok(Some(Event::Ping { ack: Ack::Required, opaque })) if opaque == [3; 8]));
            assert!(
                Session::new(&mut conn)
                    .try_event()
                    .expect("drain")
                    .is_none()
            );
        }
    }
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
