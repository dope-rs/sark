use common::protocol::Session;
use core::mem;

use common::protocol::conn::Controls;
use sark_h2::{
    conn::event::Event,
    frame::numbers::{Length, Type},
    stream::Id,
};

use crate::common::{INITIAL_SETTINGS, headers::entry, protocol::preface::Preface};
pub mod common;

use dope_test::alloc::Tracker;
use o3::buffer::storage::Shared;
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        Error, config,
        config::{Config, Settings, Validated},
        machine::Connection,
    },
    frame,
    frame::{
        Ack,
        layout::Header,
        numbers::{Flags, ParseError, SettingId},
    },
};
use sark_http::field::metadata::block::{Plan, Response};
use sark_http::{field::metadata::section::rules, literal};

use crate::common::protocol::conn::Authority;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn applies_peer_settings() {
    use common::{
        hpack::{Fields, GET},
        protocol::{conn::Control, session::Frame},
    };
    use sark_h2::frame::numbers::Increment;

    let peer = Controls::new(Ack::Required)
        .try_settings(&[(SettingId::InitialWindowSize as u16, 100_000)])
        .expect("peer settings");
    for (stream, credit) in [(0, 65_535), (1, 100_000)] {
        let mut conn = Preface::try_start().expect("server preface");
        let _ = conn.ingress().ingest(&peer).expect("apply settings");
        let ack = Header::parse(conn.protocol().output().0).expect("settings ACK");
        assert!(ack.kind == Type::Settings);
        assert!(ack.flags.contains(Flags::ACK));
        assert_eq!(ack.length.into_u32(), 0);
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::SettingsApplied)
        ));

        if stream != 0 {
            let block = Fields::new(&GET).try_encode().expect("request headers");
            Session::new(&mut conn).assert_feed(
                Frame::new(stream, &block).try_headers(Boundary::End, frame::Block::End),
            );
            Session::new(&mut conn).assert_event();
        }
        let update = Control::new(stream)
            .try_window(Increment::MAX)
            .expect("maximum increment");
        assert!(matches!(
            conn.ingress().ingest(&update),
            Err(Error::Increase(e))
                if e.value == credit && e.committed == credit && e.inc.get() == Increment::MAX
        ));
    }
}

#[test]
fn emits_settings_ack() {
    let mut conn = Connection::<Plan>::try_new().expect("server fixture");
    Preface::new(INITIAL_SETTINGS)
        .try_server(&mut conn)
        .expect("connection preface");

    Session::new(&mut conn).assert_feed(Controls::new(Ack::Complete).try_settings(&[]));
    assert!(conn.protocol().output().0.is_empty());
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::SettingsAck)
    ));
}

#[test]
fn rejects_initial_values() {
    for (id, value) in [
        (SettingId::MaxFrameSize, 15_000),
        (SettingId::EnablePush, 2),
    ] {
        let mut conn = Preface::try_start().expect("server preface");
        let peer = Controls::new(Ack::Required)
            .try_settings(&[(id as u16, value)])
            .expect("protocol fixture");
        assert!(matches!(
            conn.ingress().ingest(&peer),
            Err(Error::Setting { id: actual, value: rejected }) if actual == id && rejected == value
        ));
    }
}

#[test]
fn rejects_settings_size() {
    for (ack, flags, length) in [(Ack::Required, 0, 7), (Ack::Complete, Flags::ACK, 6)] {
        let mut conn = match ack {
            Ack::Required => Preface::try_start().expect("server preface"),
            Ack::Complete => {
                let mut conn = Connection::<Plan>::try_new().expect("server fixture");
                Preface::new(INITIAL_SETTINGS)
                    .try_server(&mut conn)
                    .expect("connection preface");
                conn
            }
        };
        let header = Header {
            length: Length::from_usize(length).expect("fixture domain"),
            kind: Type::Settings,
            flags: Flags(flags),
            stream_id: Id::CONNECTION,
        };
        let mut bytes = [0; frame::HEADER_LEN + 7];
        bytes[..frame::HEADER_LEN].copy_from_slice(&header.wire_bytes());
        assert!(matches!(
            conn.ingress().ingest(&bytes[..frame::HEADER_LEN + length]),
            Err(Error::ParseError(ParseError::SettingsSize { actual, ack: rejected }))
                if actual == length && rejected == ack
        ));
    }
}

#[test]
fn capacity_order() {
    use config::{Error, Field};
    use sark_core::manifold::lane::limits::Bound;

    let mut input = Config {
        stream_capacity: (1 << 30) + 1,
        inbound_capacity: 0,
        outbound_capacity: 0,
        recv_window_target: u32::MAX,
        ..Config::default()
    };
    input.local_settings.initial_window_size = u32::MAX;
    assert!(matches!(
        Validated::<Response>::new(input),
        Err(Error::Limit(Bound::Zero(Field::Inbound)))
    ));
    input.inbound_capacity = 1;
    assert!(matches!(
        Validated::<Response>::new(input),
        Err(Error::Limit(Bound::Zero(Field::Outbound)))
    ));
    input.outbound_capacity = Config::default().outbound_capacity;
    assert!(matches!(
        Validated::<Response>::new(input),
        Err(Error::Limit(Bound::Map { resource: Field::Stream, error }))
            if error.requested() == input.stream_capacity
    ));
    input.stream_capacity = 1;
    assert!(matches!(
        Validated::<Response>::new(input),
        Err(Error::InitialWindowOverflow { .. })
    ));
    input.local_settings.initial_window_size = 0;
    input.recv_window_target = 0;
    assert!(Validated::<Response>::new(input).is_ok());
}

#[test]
fn default_hpack_foot() {
    use sark_h2::{
        conn::{
            Build,
            build::{Egress, Headers, Ingress},
        },
        hpack::encode::Create,
    };
    use sark_http::payload::compress::dynamic::hash;

    let valid = Validated::<Response>::new(Config::default())
        .expect("default H2 configuration must be valid");
    let foot = valid.hpack_foot();
    assert_eq!(foot.arena_bytes(), 12_192);
    assert_eq!(foot.index_bytes(), 4_096);
    assert_eq!(foot.ledger_bytes(), 4_096);
    assert_eq!(foot.tail_bytes(), 20_384);
    let seed = hash::Seed::try_acquire().expect("seed");
    let open =
        || -> Result<Connection<'static, Response>, Build> { valid.open_seeded(seed.clone()) };
    let (conn, (count, mut end)) = Tracker::usage(open);
    drop(conn.expect("default connection"));
    let mut tables = [0; 2];
    let mut seen = 0;
    for n in (0..count).rev() {
        let (result, (used, start)) = Tracker::usage(|| Tracker::fail_after(n, open));
        assert_eq!(used, n);
        let bytes = mem::replace(&mut end, start) - start;
        match result.err().expect("connection allocation failure") {
            Build::Ingress(Ingress::Decoder(_)) => tables[0] = bytes,
            Build::Egress(Egress::Headers(Headers::Encoder(Create::Table(_)))) => {
                tables[1] = bytes;
            }
            _ => continue,
        }
        seen += 1;
    }
    assert_eq!(tables, [9_216, 11_312]);
    assert_eq!(foot.resident(), tables.iter().sum::<usize>());
    assert_eq!(foot.allocations(), seen);
}

#[test]
fn zst_authority_stays_free() {
    assert_eq!(
        mem::size_of::<Connection<Response>>(),
        mem::size_of::<Connection<Response, rules::RetainRaw, Shared, Authority>>(),
    );
}

#[test]
fn peer_table_sets_limit() {
    let mut config = Config::default();
    config.hpack_encoder.table = 8192;
    let initial = Validated::<Response>::new(config).expect("initial decoder capacity");
    config.local_settings.header_table_size = 64;
    let valid = Validated::<Response>::new(config).expect("small decoder");
    assert!(valid.hpack_foot() == initial.hpack_foot());
    assert_eq!(valid.hpack_foot().allocations(), 2);

    let default = Validated::<Response>::new(Config::default()).expect("default client");
    let limits = [(u32::MAX, 8192), (128, 128), (u32::MAX, 8192)];
    for (plan, local, capacity, changes) in [
        (default, 4096, 4096, &[(8192, 4096)][..]),
        (valid, 64, 8192, &limits[..]),
    ] {
        let mut conn: Connection<Response> = plan.open().expect("client");
        assert_eq!(conn.state().local().header_table_size, local);
        assert_eq!(conn.protocol().encoder().max_size(), 4096);
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("preface"),
            Some(Event::PrefaceComplete)
        ));
        for &(peer, limit) in changes {
            conn.consume(usize::MAX);
            Session::new(&mut conn).assert_feed(
                Controls::new(Ack::Required)
                    .try_settings(&[(SettingId::HeaderTableSize as u16, peer)]),
            );
            assert_eq!(conn.state().peer().header_table_size, peer);
            assert_eq!(conn.protocol().encoder().capacity(), capacity);
            assert_eq!(conn.protocol().encoder().max_size(), limit);
            let ack = Header::parse(conn.protocol().output().0).expect("settings ACK");
            assert!(ack.kind == Type::Settings && ack.flags.contains(Flags::ACK));
            assert!(matches!(
                Session::new(&mut conn).try_event().expect("peer setting"),
                Some(Event::SettingsApplied)
            ));
        }
    }
}

#[test]
fn commits_table_updates() {
    let settings = [
        (SettingId::HeaderTableSize as u16, 1024),
        (SettingId::HeaderTableSize as u16, 4096),
        (SettingId::MaxConcurrentStreams as u16, 0),
        (SettingId::MaxFrameSize as u16, 15_000),
    ];
    let shrink = [0x3f, 0xe1, 0x07, 0x3f, 0xe1, 0x1f, 0x82];
    for (batch, expected) in [(&settings[..2], &shrink[..]), (&settings[..], &[0x82][..])] {
        let mut conn = Connection::<Response>::try_new().expect("client fixture");
        Preface::new(INITIAL_SETTINGS)
            .try_client(&mut conn)
            .expect("connection preface");
        let peer = Controls::new(Ack::Required)
            .try_settings(batch)
            .expect("table settings");
        if batch.len() == 2 {
            let _ = conn.ingress().ingest(&peer).expect("valid table limits");
            conn.consume(usize::MAX);
        } else {
            assert!(matches!(
                peer.chunks(2)
                    .try_for_each(|chunk| conn.ingress().ingest(chunk).map(|_| ())),
                Err(Error::Setting {
                    id: SettingId::MaxFrameSize,
                    value: 15_000
                })
            ));
            assert!(conn.protocol().output().0.is_empty());
        }
        assert_eq!(conn.state().peer().header_table_size, 4096);
        assert_eq!(conn.protocol().encoder().max_size(), 4096);
        conn.egress()
            .request([literal!(entry(b":method", b"GET"))], Boundary::End)
            .expect("request after settings");
        assert_eq!(&conn.protocol().output().0[frame::HEADER_LEN..], expected);
    }
}

#[test]
fn settings_values() {
    let mut s = Settings::DEFAULT;
    assert_eq!(s.header_table_size, 4096);
    assert!((s.enable_push) == (config::Push::Enabled));
    assert_eq!(s.max_concurrent_streams, None);
    assert_eq!(s.initial_window_size, 65_535);
    assert_eq!(s.max_frame_size.into_u32(), 16_384);
    assert_eq!(s.max_header_list_size, None);
    assert!(matches!(
        s.apply(SettingId::InitialWindowSize, 0x8000_0000),
        Err(Error::Setting {
            id: SettingId::InitialWindowSize,
            value: 0x8000_0000,
        })
    ));
    s.apply(SettingId::HeaderTableSize, 1024)
        .expect("valid protocol fixture must be accepted");
    assert_eq!(s.header_table_size, 1024);
    s.apply(SettingId::EnablePush, 0)
        .expect("valid protocol fixture must be accepted");
    assert!((s.enable_push) == (config::Push::Disabled));
    s.apply(SettingId::MaxConcurrentStreams, 128)
        .expect("valid protocol fixture must be accepted");
    assert_eq!(s.max_concurrent_streams, Some(128));
}

#[test]
fn ignores_unknown_setting() {
    let mut conn = Preface::try_start().expect("server preface");

    let peer = Controls::new(Ack::Required)
        .try_settings(&[
            (0xff_ff, 0xdeadbeef),
            (SettingId::HeaderTableSize as u16, 9999),
        ])
        .expect("protocol fixture");
    for chunk in peer.chunks(2) {
        let _ = conn
            .ingress()
            .ingest(chunk)
            .expect("fragmented settings must be accepted");
    }
    assert_eq!(conn.state().peer().header_table_size, 9999);
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::SettingsApplied)
    ));
}
