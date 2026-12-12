use common::protocol::Session;
use common::protocol::conn::{Control, Controls};
use sark_h2::{conn::event::Event, stream::Id};
use sark_http::field::metadata::block::{Plan, Response};

use crate::common::{INITIAL_SETTINGS, protocol::preface::Preface};
pub mod common;

use sark_h2::{
    conn::machine::Connection,
    frame,
    frame::{
        Ack,
        layout::Header,
        numbers::{ErrorCode, Flags},
    },
};

#[test]
fn replies_to_ping() {
    let mut conn = Connection::<Plan>::try_new().expect("server fixture");
    Preface::new(INITIAL_SETTINGS)
        .try_server(&mut conn)
        .expect("connection preface");

    let opaque = [1u8, 2, 3, 4, 5, 6, 7, 8];
    let ping = Controls::new(Ack::Required).try_ping(opaque).expect("ping");
    for part in ping.chunks(frame::HEADER_LEN + 3) {
        let _ = conn.ingress().ingest(part).expect("ping fragment");
    }
    let out = conn.protocol().output().0;
    let h = Header::parse(out).expect("valid protocol fixture must be accepted");
    assert!((h.kind) == (frame::numbers::Type::Ping));
    assert!(h.flags.contains(Flags::ACK));
    let pong = &out[9..9 + 8];
    assert_eq!(pong, &opaque);
    assert!(matches!(
    Session::new(&mut conn).try_event().expect("decode input"),
    Some(Event::Ping {
                ack: Ack::Required,
                opaque: actual,
            }) if actual == opaque
    ));
}

#[test]
fn accepts_ping_ack() {
    let mut conn = Connection::<Plan>::try_new().expect("server fixture");
    Preface::new(INITIAL_SETTINGS)
        .try_server(&mut conn)
        .expect("connection preface");

    let opaque = [9u8; 8];
    Session::new(&mut conn).assert_feed(Controls::new(Ack::Complete).try_ping(opaque));
    assert!(conn.protocol().output().0.is_empty());
    assert!(matches!(
    Session::new(&mut conn).try_event().expect("decode input"),
    Some(Event::Ping {
                ack: Ack::Complete,
                opaque: actual,
            }) if actual == opaque
    ));
}

#[test]
fn emits_goaway() {
    let mut conn = Connection::<Plan>::try_new().expect("server fixture");
    conn.consume(usize::MAX);
    conn.goaway(ErrorCode::ProtocolError);
    let out = conn.protocol().output().0;
    let h = Header::parse(out).expect("valid protocol fixture must be accepted");
    assert!((h.kind) == (frame::numbers::Type::GoAway));
    assert!(conn.state().lifecycle().is_goaway());
    assert!(!conn.state().lifecycle().is_draining());
}

#[test]
fn rising_last() {
    use common::protocol::FeedError;
    use sark_h2::conn::{Error, Protocol};

    let mut conn = Session::<Response>::try_connect().expect("client connection");
    Session::new(&mut conn).assert_feed(Control::new(1).try_goaway(ErrorCode::NoError, &[]));
    let event = Session::new(&mut conn)
        .try_event()
        .expect("decode first GOAWAY")
        .expect("GOAWAY event");
    assert!(matches!(
        event,
        Event::GoAway {
            last_stream_id: Id::FIRST_CLIENT,
            ..
        }
    ));
    let Err(FeedError::Ingress(cause)) =
        Session::new(&mut conn).try_feed(Control::new(5).try_goaway(ErrorCode::NoError, &[]))
    else {
        panic!("increased GOAWAY")
    };
    assert_eq!(cause.code(), ErrorCode::ProtocolError);
    assert_eq!(
        cause,
        Error::Protocol(Protocol::GoAway {
            last: Id::FIRST_CLIENT,
            actual: Id::new(5).expect("id"),
        })
    );
    assert!(!conn.has_event());
}

#[test]
fn receives_goaway() {
    let mut conn = Connection::<Plan>::try_new().expect("server fixture");
    Preface::new(INITIAL_SETTINGS)
        .try_server(&mut conn)
        .expect("connection preface");

    Session::new(&mut conn)
        .assert_feed(Control::new(7).try_goaway(ErrorCode::InternalError, b"down"));
    assert!((conn.state().lifecycle().goaway()) == (Some(ErrorCode::InternalError)));
    let ev = Session::new(&mut conn)
        .try_event()
        .expect("decode input")
        .expect("valid protocol fixture must be accepted");
    let (last, error, debug) = match ev {
        Event::GoAway {
            last_stream_id: last,
            error,
            debug,
        } => Some((last, error, debug)),
        _ => None,
    }
    .expect("fixture must emit GoAway");
    assert!((last) == (Id::new(7).expect("fixture domain")));
    assert!((error) == (ErrorCode::InternalError));
    assert!(debug.chunks().flatten().eq(b"down".iter()));
}

#[test]
fn drain_advances() {
    let mut conn = Connection::<Plan>::try_new().expect("server fixture");
    let total = conn.protocol().output().0.len();
    assert!(total > 0);
    conn.consume(5);
    assert_eq!(conn.protocol().output().0.len(), total - 5);
    conn.consume(usize::MAX);
    assert!(conn.protocol().output().0.is_empty());
}

#[test]
fn ping_appends_frame() {
    let mut conn = Connection::<Plan>::try_new().expect("server fixture");
    let before = conn.protocol().output().0.len();
    conn.ping([7u8; 8])
        .expect("valid protocol fixture must be accepted");
    let after = conn.protocol().output().0;
    assert!(after.len() > before);
    let wire = &after[before..];
    let h = Header::parse(wire).expect("valid protocol fixture must be accepted");
    assert!((h.kind) == (frame::numbers::Type::Ping));
    assert_eq!(h.flags.0, 0);
}

#[test]
fn client_replies_to_ping() {
    let mut conn = Connection::<Response>::try_new().expect("client fixture");
    Preface::new(INITIAL_SETTINGS)
        .try_client(&mut conn)
        .expect("connection preface");

    let opaque = [42u8; 8];
    Session::new(&mut conn).assert_feed(Controls::new(Ack::Required).try_ping(opaque));
    let out = conn.protocol().output().0;
    let h = Header::parse(out).expect("valid protocol fixture must be accepted");
    assert!((h.kind) == (frame::numbers::Type::Ping));
    assert!(h.flags.contains(Flags::ACK));
}
