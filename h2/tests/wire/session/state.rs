use crate::common::capacity::RESPONSE_OK;
use crate::common::protocol::Session;
use crate::common::{
    hpack::{Fields, GET},
    protocol::{
        conn::Control,
        session::{Frame, Wire},
    },
};
use sark_core::http::field::metadata::{block::Plan, map::record::Entry};
use sark_core::{manifold::stream::Boundary, route::fault::Full};
use sark_h2::{
    conn::{Error, Protocol},
    frame::{self, numbers::ErrorCode},
    stream::{self, Id},
};

#[test]
fn idle_frames() {
    for wire in [
        Frame::new(7, b"x").try_data(Boundary::More).expect("data"),
        Control::new(7).try_reset(ErrorCode::Cancel).expect("reset"),
        Control::new(7).try_window(100).expect("window"),
    ] {
        let mut conn = Session::<Plan>::try_connect().expect("server");
        assert!(matches!(
            conn.ingress().ingest(&wire),
            Err(Error::Protocol(Protocol::Idle(id))) if id.into_u32() == 7
        ));
    }
}

#[test]
fn late_frames() {
    let id = Id::FIRST_CLIENT;
    let get = Fields::new(&GET).try_encode().expect("request");
    let tail = Fields::new(&[Entry::new(b"x-trailer", b"v")])
        .try_encode()
        .expect("trailer");
    let data = Frame::new(1, b"x").try_data(Boundary::More).expect("data");
    for (end, reply, late) in [
        (Boundary::More, false, &get),
        (Boundary::End, true, &get),
        (Boundary::End, false, &tail),
    ] {
        let request = Frame::new(1, &get)
            .try_headers(end, frame::Block::End)
            .expect("request");
        let headers = Frame::new(1, late)
            .try_headers(Boundary::End, frame::Block::End)
            .expect("late headers");
        for (wire, debit) in [(&data, 1), (&headers, 0)] {
            let mut conn = Session::<Plan>::try_connect().expect("server");
            let _ = conn.ingress().ingest(&request).expect("request");
            Session::new(&mut conn).assert_event();
            if end == Boundary::More {
                let (key, _) = conn.state().streams().get(id).expect("active");
                conn.egress()
                    .try_cancel(key, ErrorCode::Cancel)
                    .expect("cancel");
            } else if reply {
                conn.egress()
                    .respond(id, RESPONSE_OK, Boundary::End)
                    .expect("response");
            }
            let remote = end == Boundary::End && !reply;
            let state = conn
                .state()
                .streams()
                .get(id)
                .map(|(_, value)| value.state());
            assert!(state == remote.then_some(stream::State::HalfClosedRemote));
            conn.consume(usize::MAX);
            let window = conn.state().flow().recv_window().value();
            let _ = conn.ingress().ingest(wire).expect("late frame");
            Wire::new(conn.protocol().output().0).assert_reset(id, ErrorCode::StreamClosed);
            assert_eq!(conn.state().flow().recv_window().value(), window - debit);
            if remote {
                Session::new(&mut conn).try_drain().expect("drain");
                assert!(conn.state().streams().get(id).is_none());
            } else if reply {
                assert!(conn.next_event().is_none());
            }
        }
    }
}

#[test]
fn closed_reset_is_ignored() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    Session::new(&mut conn)
        .assert_feed(Frame::new(1, &block).try_headers(Boundary::More, frame::Block::End));
    Session::new(&mut conn).assert_event();
    Session::new(&mut conn).assert_feed(Control::new(1).try_reset(ErrorCode::Cancel));
    Session::new(&mut conn).assert_event();
    assert!(!conn.state().streams().get(Id::FIRST_CLIENT).is_some());
    conn.consume(usize::MAX);

    Session::new(&mut conn).assert_feed(Control::new(1).try_reset(ErrorCode::Cancel));
    assert!(conn.next_event().is_none());
    assert!(conn.protocol().output().0.is_empty());
}

#[test]
fn rejects_bad_reset_size() {
    let mut conn = Session::<Plan>::try_connect().expect("server");
    let bytes = [0, 0, 3, 3, 0, 0, 0, 0, 1, 0, 0, 0];
    assert!(matches!(
        conn.ingress().ingest(&bytes[..]),
        Err(Error::ParseError(frame::numbers::ParseError::FrameSize {
            kind: frame::numbers::Type::RstStream,
            actual: 3,
            expected: 4,
        }))
    ));
}

#[test]
fn caps_continuations() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");
    let cap = conn
        .state()
        .local()
        .max_header_list_size
        .expect("protocol scenario precondition") as usize;

    let first = vec![0u8; cap - 1];
    Session::new(&mut conn)
        .assert_feed(Frame::new(1, &first).try_headers(Boundary::More, frame::Block::More));

    let flood = vec![0u8; 4096];
    assert!(matches!(
        conn.ingress()
            .ingest(&Frame::new(1, &flood).try_continue(frame::Block::More).expect("protocol fixture")),
        Err(Error::HeaderList(Full {
            used,
            added: 4096,
            limit,
        })) if used == cap - 1 && limit == cap
    ));
}
