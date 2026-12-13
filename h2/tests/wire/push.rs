use crate::common::{
    headers,
    hpack::{Fields, GET},
    protocol::{
        Session,
        conn::Controls,
        session::{Authority, Frame, Wire},
    },
};
use o3::buffer::storage::Shared;
use sark_core::http::field::metadata::{
    block::Response, map::record::Entry, section::rules::RetainRaw,
};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        Error, Protocol, Push,
        config::{self, Config, Settings, Validated},
        event::Event,
        machine::Connection,
    },
    frame::{self, Ack, numbers::ErrorCode},
    stream::{self, Id},
};

#[test]
fn disabled_push_ack() {
    let plan = Validated::new(Config {
        local_settings: Settings {
            enable_push: config::Push::Disabled,
            ..Settings::DEFAULT
        },
        recv_window_target: 65_535,
        ..Config::default()
    })
    .expect("configuration");
    let block = Fields::new(&[GET[0], GET[1], Entry::new(b":path", b"/a"), GET[3]])
        .try_encode()
        .expect("promise");
    let push = Frame::new(1, &block)
        .try_push(2, frame::Block::End)
        .expect("push");
    {
        let mut before: Connection<Response, RetainRaw, Shared, Authority> =
            plan.open().expect("client");
        Session::new(&mut before).try_prime().expect("preface");
        before
            .egress()
            .request(headers::GET, Boundary::End)
            .expect("parent");
        before.consume(usize::MAX);
        let _ = before.ingress().ingest(&push).expect("before ACK");
        assert!(matches!(
            Session::new(&mut before).try_event(),
            Ok(Some(Event::PushPromise { .. }))
        ));
        assert!(matches!(
            before.state().streams().get(Id::FIRST_SERVER),
            Some((_, value)) if value.state() == stream::State::ReservedRemote
        ));
    }
    let mut after: Connection<Response> = plan.open().expect("client");
    Session::new(&mut after).try_prime().expect("preface");
    Session::new(&mut after).assert_feed(Controls::new(Ack::Complete).try_settings(&[]));
    assert!(matches!(
        Session::new(&mut after).try_event(),
        Ok(Some(Event::SettingsAck))
    ));
    after
        .egress()
        .request(headers::GET, Boundary::End)
        .expect("parent");
    after.consume(usize::MAX);
    assert!(matches!(
        after.ingress().ingest(&push),
        Err(Error::Protocol(Protocol::Push(Push::Disabled)))
    ));
    assert!(after.state().streams().get(Id::FIRST_SERVER).is_none());
    assert!(after.next_event().is_none());
}

#[test]
fn push_respects_capacity() {
    let mut conn = Connection::<Response, RetainRaw, Shared, Authority>::with_config(Config {
        recv_window_target: 65_535,
        stream_capacity: 2,
        ..Config::default()
    })
    .expect("client");
    Session::new(&mut conn).try_prime().expect("preface");
    conn.egress()
        .request(headers::GET, Boundary::End)
        .expect("request");
    conn.consume(usize::MAX);

    let block = Fields::new(&GET).try_encode().expect("HPACK");
    Session::new(&mut conn).assert_feed(Frame::new(1, &block[..1]).try_push(2, frame::Block::More));
    Session::new(&mut conn).assert_feed(Frame::new(1, &block[1..]).try_continue(frame::Block::End));
    assert!(matches!(
        conn
            .state()
            .streams()
            .get(Id::FIRST_SERVER),
        Some((_, value)) if value.state() == stream::State::ReservedRemote
    ));

    Session::new(&mut conn).try_drain().expect("drain input");
    Session::new(&mut conn).assert_feed(Frame::new(1, &block).try_push(4, frame::Block::End));
    let next = Id::new(4).expect("next stream");
    Wire::new(conn.protocol().output().0).assert_reset(next, ErrorCode::RefusedStream);
    assert!(conn.state().streams().get(next).is_none());
}

#[test]
fn all_push_hpack_splits() {
    let path = b"/promised";
    let block = Fields::new(&[
        GET[0],
        GET[1],
        Entry::new(b":path", path),
        Entry::new(b":authority", b"example.com"),
    ])
    .try_encode()
    .expect("promise");
    let plan = Validated::new(Config::default()).expect("configuration");
    for split in 0..=block.len() {
        let mut conn: Connection<Response, RetainRaw, Shared, Authority> =
            plan.open().expect("client");
        Session::new(&mut conn).try_prime().expect("preface");
        Session::new(&mut conn).try_start().expect("parent");
        Session::new(&mut conn)
            .assert_feed(Frame::new(1, &block[..split]).try_push(2, frame::Block::More));
        assert!(conn.next_event().is_none());
        Session::new(&mut conn)
            .assert_feed(Frame::new(1, &block[split..]).try_continue(frame::Block::End));
        let Some(Event::PushPromise {
            promised_stream_id: id,
            head,
            ..
        }) = Session::new(&mut conn).try_event().expect("decode promise")
        else {
            panic!("missing promise at cut {split}");
        };
        assert_eq!(id, Id::FIRST_SERVER);
        assert!(
            head.into_parts()
                .0
                .iter()
                .any(|field| field.name == b":path" && field.value == path)
        );
    }
}
