use crate::common::protocol::Session;
use common::{
    hpack::{Fields, GET},
    protocol::{
        conn::Control,
        session::{Frame, Wire},
    },
};
use sark_h2::frame::numbers::{Length, Type};

use crate::common::headers::entry;
pub mod common;

use sark_core::manifold::stream::Boundary;
use sark_h2::{
    ServerRole,
    conn::{Error, Protocol},
    frame,
    frame::{
        layout::Header,
        numbers::{ErrorCode, Flags},
    },
    stream,
    stream::Id,
};
use sark_http::field::{self, metadata::map::record::Entry};

#[test]
fn idle_data_is_conn_error() {
    let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");
    assert!(matches!(
        conn.ingress()
            .ingest(&Frame::new(7, b"x").try_data(Boundary::More).expect("protocol fixture")),
        Err(Error::Protocol(Protocol::Idle(id))) if id == Id::new(7).expect("fixture domain")
    ));
}

#[test]
fn idle_reset_is_conn_error() {
    let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");
    assert!(matches!(
        conn.ingress()
            .ingest(&Control::new(7).try_reset(ErrorCode::Cancel).expect("protocol fixture")),
        Err(Error::Protocol(Protocol::Idle(id))) if id == Id::new(7).expect("fixture domain")
    ));
}

#[test]
fn idle_window_errors() {
    let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");
    assert!(matches!(
        conn.ingress().ingest(&Control::new(7).try_window(100).expect("protocol fixture")),
        Err(Error::Protocol(Protocol::Idle(id))) if id == Id::new(7).expect("fixture domain")
    ));
}

#[test]
fn reset_rejects_frames() {
    let block = Fields::new(&GET).try_encode().expect("GET fixture");
    let request = Frame::new(1, &block)
        .try_headers(Boundary::More, frame::Block::End)
        .expect("open request");
    for (case, data) in [
        ("reset_data_emits_closed", true),
        ("reset_headers_close", false),
    ] {
        let mut conn = Session::<ServerRole>::try_connect().expect(case);
        let _ = conn.ingress().ingest(&request).expect(case);
        assert!(
            Session::new(&mut conn)
                .try_event()
                .expect("decode input")
                .is_some(),
            "{case}: request event"
        );
        let key = conn
            .status()
            .streams()
            .get(Id::FIRST_CLIENT)
            .map(|(key, _)| key)
            .expect(case);
        conn.streams()
            .try_cancel(key, ErrorCode::Cancel)
            .expect(case);
        assert!(
            !conn.status().streams().get(Id::FIRST_CLIENT).is_some(),
            "{case}: cancelled stream"
        );
        conn.transfer().drain(usize::MAX);

        let window = data.then(|| conn.status().flow().recv_window().value());
        let late = if data {
            Frame::new(1, b"x").try_data(Boundary::More)
        } else {
            Frame::new(1, &block).try_headers(Boundary::End, frame::Block::End)
        };
        let _ = conn.ingress().ingest(&late.expect(case)).expect(case);
        assert_eq!(
            Wire::new(conn.output().0).try_reset().expect(case),
            Some((Id::FIRST_CLIENT, ErrorCode::StreamClosed)),
            "{case}"
        );
        if let Some(window) = window {
            assert_eq!(
                conn.status().flow().recv_window().value(),
                window - 1,
                "{case}"
            );
        }
    }
}

#[test]
fn closed_rejects_frames() {
    let block = Fields::new(&GET).try_encode().expect("GET fixture");
    let request = Frame::new(1, &block)
        .try_headers(Boundary::End, frame::Block::End)
        .expect("finished request");
    for (case, data) in [
        ("closed_data_emits_reset", true),
        ("closed_headers_emit_reset", false),
    ] {
        let mut conn = Session::<ServerRole>::try_connect().expect(case);
        let _ = conn.ingress().ingest(&request).expect(case);
        assert!(
            Session::new(&mut conn)
                .try_event()
                .expect("decode input")
                .is_some(),
            "{case}: request event"
        );
        conn.streams()
            .headers()
            .respond(
                Id::FIRST_CLIENT,
                [field::literal!(entry(b":status", b"200"))],
                Boundary::End,
            )
            .expect(case);
        assert!(
            !conn.status().streams().get(Id::FIRST_CLIENT).is_some(),
            "{case}: finished stream"
        );
        conn.transfer().drain(usize::MAX);

        if data {
            let window = conn.status().flow().recv_window().value();
            let late = Frame::new(1, b"x").try_data(Boundary::More).expect(case);
            let _ = conn
                .ingress()
                .ingest(&late)
                .expect("closed DATA keeps connection flow control");
            assert_eq!(
                conn.status().flow().recv_window().value(),
                window - 1,
                "{case}"
            );
        } else {
            let _ = conn
                .ingress()
                .ingest(&request)
                .expect("closed HEADERS keep HPACK state");
        }
        assert_eq!(
            Wire::new(conn.output().0).try_reset().expect(case),
            Some((Id::FIRST_CLIENT, ErrorCode::StreamClosed)),
            "{case}"
        );
        assert!(conn.next().is_none(), "{case}");
    }
}

#[test]
fn closed_reset_is_ignored() {
    let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");
    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    let _ = conn
        .ingress()
        .ingest(
            &Frame::new(1, &block)
                .try_headers(Boundary::More, frame::Block::End)
                .expect("protocol fixture"),
        )
        .expect("protocol scenario precondition");
    assert!(
        Session::new(&mut conn)
            .try_event()
            .expect("decode input")
            .is_some(),
        "scenario emits the expected event"
    );
    let _ = conn
        .ingress()
        .ingest(
            &Control::new(1)
                .try_reset(ErrorCode::Cancel)
                .expect("protocol fixture"),
        )
        .expect("protocol scenario precondition");
    assert!(
        Session::new(&mut conn)
            .try_event()
            .expect("decode input")
            .is_some(),
        "scenario emits the expected event"
    );
    assert!(
        !conn
            .status()
            .streams()
            .get(Id::new(1).expect("fixture domain"))
            .is_some()
    );
    conn.transfer().drain(usize::MAX);

    let _ = conn
        .ingress()
        .ingest(
            &Control::new(1)
                .try_reset(ErrorCode::Cancel)
                .expect("protocol fixture"),
        )
        .expect("protocol scenario precondition");
    assert!(conn.next().is_none());
    assert!(conn.output().0.is_empty());
}

#[test]
fn remote_end_rejects() {
    let block = Fields::new(&GET).try_encode().expect("GET fixture");
    let request = Frame::new(1, &block)
        .try_headers(Boundary::End, frame::Block::End)
        .expect("finished request");
    for (case, data) in [
        ("remote_data_resets", true),
        ("remote_headers_reset", false),
    ] {
        let mut conn = Session::<ServerRole>::try_connect().expect(case);
        let _ = conn.ingress().ingest(&request).expect(case);
        assert!(
            Session::new(&mut conn)
                .try_event()
                .expect("decode input")
                .is_some(),
            "{case}: request event"
        );
        assert!(
            conn.status()
                .streams()
                .get(Id::FIRST_CLIENT)
                .map(|(_, value)| value.state())
                == Some(stream::State::HalfClosedRemote),
            "{case}"
        );
        conn.transfer().drain(usize::MAX);

        let window = data.then(|| conn.status().flow().recv_window().value());
        let late = if data {
            Frame::new(1, b"x").try_data(Boundary::More)
        } else {
            let trailing = Fields::new(&[Entry::new(b"x-trailer", b"v")])
                .try_encode()
                .expect(case);
            Frame::new(1, &trailing).try_headers(Boundary::End, frame::Block::End)
        };
        let _ = conn.ingress().ingest(&late.expect(case)).expect(case);
        assert_eq!(
            Wire::new(conn.output().0).try_reset().expect(case),
            Some((Id::FIRST_CLIENT, ErrorCode::StreamClosed)),
            "{case}"
        );
        if let Some(window) = window {
            assert_eq!(
                conn.status().flow().recv_window().value(),
                window - 1,
                "{case}"
            );
        }
        Session::new(&mut conn).try_drain().expect(case);
        assert!(
            !conn.status().streams().get(Id::FIRST_CLIENT).is_some(),
            "{case}"
        );
    }
}

#[test]
fn rejects_bad_reset_size() {
    let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");
    let mut bytes = Vec::new();
    bytes.extend_from_slice(
        &Header {
            length: Length::new(3).expect("fixture domain"),
            kind: Type::RstStream,
            flags: Flags(0),
            stream_id: Id::new(1).expect("fixture domain"),
        }
        .wire_bytes(),
    );
    bytes.extend_from_slice(&[0u8; 3]);
    assert!(matches!(
        conn.ingress().ingest(&bytes),
        Err(Error::ParseError(frame::numbers::ParseError::FrameSize {
            kind: frame::numbers::Type::RstStream,
            actual: 3,
            expected: 4,
        }))
    ));
}

#[test]
fn caps_continuations() {
    let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");
    let cap = conn
        .status()
        .local()
        .max_header_list_size
        .expect("protocol scenario precondition") as usize;

    let first = vec![0u8; cap - 1];
    let _ = conn
        .ingress()
        .ingest(
            &Frame::new(1, &first)
                .try_headers(Boundary::More, frame::Block::More)
                .expect("protocol fixture"),
        )
        .expect("protocol scenario precondition");

    let flood = vec![0u8; 4096];
    assert!(matches!(
        conn.ingress()
            .ingest(&Frame::new(1, &flood).try_continue(frame::Block::More).expect("protocol fixture")),
        Err(Error::HeaderList {
            used,
            incoming: 4096,
            limit,
        }) if used == cap - 1 && limit == cap
    ));
}
