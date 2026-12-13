use common::{
    hpack::{Fields, GET},
    protocol::{
        Session,
        conn::{Control, Controls},
        session::{Authority, Frame, Wire},
    },
};
use sark_h2::Endpoint;

use crate::common::headers::entry;
pub mod common;

use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        Error, Protocol, config,
        config::{Config, Settings},
        machine::Connection,
    },
    frame,
    frame::{
        Ack,
        layout::Header,
        numbers::{ErrorCode, SettingId},
    },
    stream,
    stream::Id,
};
use sark_http::field::metadata::block::{Plan, Response};
use sark_http::field::metadata::map::record::Entry;
use sark_http::literal;

#[test]
fn reuses_resource_capacity() {
    let mut local = Settings::DEFAULT;
    local.max_concurrent_streams = Some(10);
    let mut conn = Connection::<Plan>::with_config(config::Config {
        local_settings: local,
        recv_window_target: 65_535,
        stream_capacity: 1,
        ..Config::default()
    })
    .expect("protocol scenario precondition");
    Session::new(&mut conn)
        .try_prime()
        .expect("protocol fixture");
    let block = Fields::new(&GET).try_encode().expect("protocol fixture");

    Session::new(&mut conn)
        .assert_feed(Frame::new(1, &block).try_headers(Boundary::End, frame::Block::End));
    Session::new(&mut conn).try_drain().expect("drain input");
    conn.consume(usize::MAX);
    Session::new(&mut conn)
        .assert_feed(Frame::new(3, &block).try_headers(Boundary::End, frame::Block::End));
    Wire::new(conn.protocol().output().0).assert_reset(
        Id::new(3).expect("fixture domain"),
        ErrorCode::RefusedStream,
    );

    conn.egress()
        .respond(
            Id::FIRST_CLIENT,
            [literal!(entry(b":status", b"200"))],
            Boundary::End,
        )
        .expect("protocol scenario precondition");
    assert_eq!(conn.state().streams().active_len(), 0);
    conn.consume(usize::MAX);
    Session::new(&mut conn)
        .assert_feed(Frame::new(5, &block).try_headers(Boundary::End, frame::Block::End));
    assert!(
        conn.state()
            .streams()
            .get(Id::new(5).expect("fixture domain"))
            .is_some()
    );
}

#[test]
fn reuses_peer_limit() {
    let mut conn = Connection::<Response>::with_config(config::Config {
        local_settings: Settings::DEFAULT,
        recv_window_target: 65_535,
        stream_capacity: 2,
        ..Config::default()
    })
    .expect("protocol scenario precondition");
    Session::new(&mut conn)
        .try_prime()
        .expect("protocol fixture");
    Session::new(&mut conn).assert_feed(
        Controls::new(Ack::Required).try_settings(&[(SettingId::MaxConcurrentStreams as u16, 1)]),
    );
    Session::new(&mut conn).try_drain().expect("drain input");

    let request = [literal!(entry(b":method", b"GET"))];
    assert!(
        (conn
            .egress()
            .request(request, Boundary::End)
            .expect("protocol scenario precondition"))
            == (Id::FIRST_CLIENT)
    );
    assert!(matches!(
        conn.egress().request(request, Boundary::End),
        Err(error @ Error::StreamLimit {
            active: 1,
            limit: 1
        }) if error.is_pressure()
    ));

    let response = Fields::new(&[Entry::new(b":status", b"200")])
        .try_encode()
        .expect("protocol fixture");
    Session::new(&mut conn)
        .assert_feed(Frame::new(1, &response).try_headers(Boundary::End, frame::Block::End));
    Session::new(&mut conn).try_drain().expect("drain input");
    assert!(
        (conn
            .egress()
            .request(request, Boundary::End)
            .expect("protocol scenario precondition"))
            == (Id::new(3).expect("fixture domain"))
    );
}

#[test]
fn zero_limit_keeps_slots() {
    let mut local = Settings::DEFAULT;
    local.max_concurrent_streams = Some(0);
    let mut conn = Connection::<Plan>::with_config(config::Config {
        local_settings: local,
        recv_window_target: 65_535,
        stream_capacity: 1,
        ..Config::default()
    })
    .expect("protocol scenario precondition");
    Session::new(&mut conn)
        .try_prime()
        .expect("protocol fixture");
    Session::new(&mut conn).assert_feed(
        Frame::new(
            1,
            &Fields::new(&GET).try_encode().expect("protocol fixture"),
        )
        .try_headers(Boundary::End, frame::Block::End),
    );
    assert_eq!(conn.state().streams().active_len(), 0);
    Wire::new(conn.protocol().output().0).assert_reset(Id::FIRST_CLIENT, ErrorCode::RefusedStream);
}

#[test]
fn goaway_tracks_peer_id() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");

    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    Session::new(&mut conn)
        .assert_feed(Frame::new(1, &block).try_headers(Boundary::End, frame::Block::End));
    Session::new(&mut conn).assert_event();
    Session::new(&mut conn)
        .assert_feed(Frame::new(3, &block).try_headers(Boundary::End, frame::Block::End));
    Session::new(&mut conn).assert_event();
    Session::new(&mut conn)
        .assert_feed(Frame::new(5, &block).try_headers(Boundary::End, frame::Block::End));
    Session::new(&mut conn).assert_event();

    conn.consume(usize::MAX);
    conn.goaway(ErrorCode::NoError);

    let out = conn.protocol().output().0;
    let h = Header::parse(out).expect("protocol scenario precondition");
    assert!((h.kind) == (frame::numbers::Type::GoAway));
    let payload = &out[9..];
    let last = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]) & 0x7fff_ffff;
    assert_eq!(last, 5);
}

#[test]
fn window_update_expands() {
    let mut conn = Session::<Response, Authority>::try_connect().expect("protocol fixture");

    let id = conn
        .egress()
        .request([literal!(entry(b":method", b"POST"))], Boundary::More)
        .expect("protocol scenario precondition");
    let before = conn
        .state()
        .streams()
        .get(id)
        .map(|(_, value)| value.send_window())
        .expect("protocol scenario precondition")
        .value();
    Session::new(&mut conn).assert_feed(Control::new(id.into_u32()).try_window(1000));
    let after = conn
        .state()
        .streams()
        .get(id)
        .map(|(_, value)| value.send_window())
        .expect("protocol scenario precondition")
        .value();
    assert_eq!(after, before + 1000);
}

#[test]
fn server_rejects_push() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");

    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    Session::new(&mut conn)
        .assert_feed(Frame::new(1, &block).try_headers(Boundary::More, frame::Block::End));
    Session::new(&mut conn).assert_event();

    let pp_block = Fields::new(&[Entry::new(b":path", b"/a")])
        .try_encode()
        .expect("protocol fixture");
    assert!(matches!(
        conn.ingress().ingest(
            &Frame::new(1, &pp_block)
                .try_push(2, frame::Block::End)
                .expect("protocol fixture")
        ),
        Err(Error::Protocol(Protocol::Push(sark_h2::conn::Push::Server)))
    ));
}

#[test]
fn reset_emits_and_evicts() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");

    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    Session::new(&mut conn)
        .assert_feed(Frame::new(1, &block).try_headers(Boundary::More, frame::Block::End));
    Session::new(&mut conn).assert_event();
    conn.consume(usize::MAX);

    let key = conn
        .state()
        .streams()
        .get(Id::FIRST_CLIENT)
        .map(|(key, _)| key)
        .expect("active fixture stream");
    conn.egress()
        .try_cancel(key, ErrorCode::Cancel)
        .expect("active stream cancellation");
    assert!(!conn.state().streams().get(Id::FIRST_CLIENT).is_some());
    let out = conn.protocol().output().0;
    let h = Header::parse(out).expect("protocol scenario precondition");
    assert!((h.kind) == (frame::numbers::Type::RstStream));
}

#[test]
fn rejects_peer_parity() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");

    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    assert!(matches!(
        conn.ingress()
            .ingest(&Frame::new(2, &block).try_headers(Boundary::More, frame::Block::End).expect("protocol fixture")),
        Err(Error::Protocol(Protocol::Peer {
            actual,
            last,
            endpoint: Endpoint::Server,
        })) if actual == Id::FIRST_SERVER && last == stream::Id::CONNECTION
    ));
}

#[test]
fn sparse_drain() {
    use sark_core::manifold::schedule::Quiescence;
    use sark_h2::conn::{event::Event, machine::ops::Drain};

    let mut conn = Connection::<Plan>::with_config(Config {
        stream_capacity: 4,
        ..Config::default()
    })
    .expect("four stream slots");
    Session::new(&mut conn).try_prime().expect("preface");
    let block = Fields::new(&GET).try_encode().expect("request headers");
    let [front, overflow, shifted] = [1, 2_049, 18_433].map(|raw| {
        Session::new(&mut conn)
            .assert_feed(Frame::new(raw, &block).try_headers(Boundary::More, frame::Block::End));
        let Some(Event::Head {
            stream_id: sid,
            boundary: Boundary::More,
            ..
        }) = Session::new(&mut conn).try_event().expect("request head")
        else {
            panic!("missing request head");
        };
        assert_eq!(sid.id().into_u32(), raw);
        sid
    });
    assert!(matches!(
        Drain::begin(conn.egress(), Quiescence::Busy),
        Drain::Pending
    ));
    assert!(matches!(
        frame::payload::Payload::parse(conn.protocol().output().0),
        Ok((frame::payload::Payload::GoAway(go), _))
            if go.last().into_u32() == 18_433 && go.error() == ErrorCode::NoError
    ));
    conn.consume(usize::MAX);
    Session::new(&mut conn)
        .assert_feed(Frame::new(18_435, &block).try_headers(Boundary::End, frame::Block::End));
    Wire::new(conn.protocol().output().0).assert_reset(
        Id::new(18_435).expect("next stream"),
        ErrorCode::RefusedStream,
    );

    conn.consume(usize::MAX);
    let order = [overflow, front, shifted];
    for key in order {
        Session::new(&mut conn)
            .assert_feed(Frame::new(key.id().into_u32(), b"x").try_data(Boundary::End));
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("final DATA"),
            Some(Event::Data { stream_id: sid, boundary: Boundary::End, .. }) if sid == key
        ));
        conn.egress()
            .respond_key(key, [literal!(entry(b":status", b"200"))], Boundary::End)
            .expect("admitted response");
    }
    for key in order {
        let reply = Header::parse(conn.protocol().output().0).expect("drained response");
        assert_eq!(reply.stream_id, key.id());
        assert!(reply.kind == frame::numbers::Type::Headers);
        assert!(reply.flags.contains(frame::numbers::Flags::END_STREAM));
        conn.consume(frame::HEADER_LEN + reply.length.into_usize());
    }
    assert_eq!(conn.state().streams().active_len(), 0);
}
