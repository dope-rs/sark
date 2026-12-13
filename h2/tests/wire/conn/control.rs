use crate::common::{
    INITIAL_SETTINGS,
    protocol::{
        FeedError, Session,
        conn::{Control, Controls},
        preface::Preface,
    },
};
use sark_core::http::field::metadata::block::{Plan, Response};
use sark_h2::{
    conn::{Error, Protocol, event::Event, machine::Connection},
    frame::{
        self, Ack,
        layout::Header,
        numbers::{ErrorCode, Flags, Type},
    },
    stream::Id,
};

#[test]
fn server_ping() {
    for (ack, opaque, width) in [
        (
            Ack::Required,
            [1, 2, 3, 4, 5, 6, 7, 8],
            frame::HEADER_LEN + 3,
        ),
        (Ack::Complete, [9; 8], frame::HEADER_LEN + 8),
    ] {
        let mut conn = Connection::<Plan>::try_new().expect("server");
        Preface::new(INITIAL_SETTINGS)
            .try_server(&mut conn)
            .expect("preface");
        let ping = Controls::new(ack).try_ping(opaque).expect("ping");
        for part in ping.chunks(width) {
            let _ = conn.ingress().ingest(part).expect("ping fragment");
        }
        let out = conn.protocol().output().0;
        if ack == Ack::Required {
            let header = Header::parse(out).expect("reply");
            assert_eq!(header.kind, Type::Ping);
            assert!(header.flags.contains(Flags::ACK));
            assert_eq!(&out[frame::HEADER_LEN..], &opaque);
        } else {
            assert!(out.is_empty());
        }
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("ping"),
            Some(Event::Ping { ack: kind, opaque: bytes }) if kind == ack && bytes == opaque
        ));
    }
}

#[test]
fn emits_goaway() {
    let mut conn = Connection::<Plan>::try_new().expect("server");
    conn.consume(usize::MAX);
    conn.goaway(ErrorCode::ProtocolError);
    let header = Header::parse(conn.protocol().output().0).expect("goaway");
    assert_eq!(header.kind, Type::GoAway);
    assert!(conn.state().lifecycle().is_goaway());
    assert!(!conn.state().lifecycle().is_draining());
}

#[test]
fn rising_last() {
    let mut conn = Session::<Response>::try_connect().expect("client");
    Session::new(&mut conn).assert_feed(Control::new(1).try_goaway(ErrorCode::NoError, &[]));
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("goaway"),
        Some(Event::GoAway {
            last_stream_id: Id::FIRST_CLIENT,
            ..
        })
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
    let mut conn = Connection::<Plan>::try_new().expect("server");
    Preface::new(INITIAL_SETTINGS)
        .try_server(&mut conn)
        .expect("preface");
    let code = ErrorCode::InternalError;
    Session::new(&mut conn).assert_feed(Control::new(7).try_goaway(code, b"down"));
    assert_eq!(conn.state().lifecycle().goaway(), Some(code));
    let Some(Event::GoAway {
        last_stream_id: last,
        error,
        debug,
    }) = Session::new(&mut conn).try_event().expect("goaway")
    else {
        panic!("goaway")
    };
    assert_eq!(last, Id::new(7).expect("stream"));
    assert_eq!(error, code);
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
    let mut conn = Connection::<Plan>::try_new().expect("server");
    let before = conn.protocol().output().0.len();
    conn.ping([7; 8]).expect("ping");
    let out = &conn.protocol().output().0[before..];
    let header = Header::parse(out).expect("appended ping");
    assert_eq!(header.kind, Type::Ping);
    assert_eq!(header.flags.0, 0);
}

#[test]
fn client_replies_to_ping() {
    let mut conn = Connection::<Response>::try_new().expect("client");
    Preface::new(INITIAL_SETTINGS)
        .try_client(&mut conn)
        .expect("preface");
    Session::new(&mut conn).assert_feed(Controls::new(Ack::Required).try_ping([42; 8]));
    let header = Header::parse(conn.protocol().output().0).expect("reply");
    assert_eq!(header.kind, Type::Ping);
    assert!(header.flags.contains(Flags::ACK));
}
