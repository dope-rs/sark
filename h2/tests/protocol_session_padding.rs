use common::protocol::{
    Session,
    conn::{Control, Controls},
    session::{Frame, Wire},
};
use sark_h2::{conn::event::Event, frame::numbers::Limit};

pub mod common;

use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        Error,
        config::{Config, Settings},
    },
    flow::Receive,
    frame::numbers::ErrorCode,
    stream::Id,
};

#[test]
fn padding_debits_wire() {
    let mut conn = Session::try_get(Config {
        local_settings: Settings {
            initial_window_size: 4,
            ..Settings::DEFAULT
        },
        recv_window_target: 65_535,
        ..Config::default()
    })
    .expect("open GET stream");
    Session::new(&mut conn).assert_event();
    conn.consume(usize::MAX);
    let conn_old = conn.state().flow().recv_window().value();
    Session::new(&mut conn).assert_feed(Frame::new(1, b"x").try_padded(Boundary::End, 2));

    assert!(
        matches!(Session::new(&mut conn).try_event().expect("decode input"), Some(Event::Data {
            data,
            boundary: Boundary::End,
            ..
        })
            if data.chunks().flatten().eq(b"x".iter()))
    );
    assert_eq!(conn.state().flow().recv_window().value(), conn_old - 4);
    assert_eq!(
        conn.state()
            .streams()
            .get(Id::FIRST_CLIENT)
            .map(|(_, value)| value.recv_window())
            .map(|flow| flow.value()),
        Some(0)
    );
}

#[test]
fn padding_resets_stream() {
    let mut conn = Session::try_get(Config {
        local_settings: Settings {
            initial_window_size: 3,
            ..Settings::DEFAULT
        },
        recv_window_target: 65_535,
        ..Config::default()
    })
    .expect("open GET stream");
    Session::new(&mut conn).assert_event();
    conn.consume(usize::MAX);
    let before = conn.state().flow().recv_window().value();
    Session::new(&mut conn).assert_feed(Frame::new(1, b"x").try_padded(Boundary::More, 2));
    assert!(matches!(
        Session::new(&mut conn).try_event(),
        Ok(Some(Event::Data { data, boundary: Boundary::More, .. }))
            if data.chunks().flatten().eq(b"x".iter())
    ));
    assert_eq!(conn.state().flow().recv_window().value(), before - 4);
    assert_eq!(
        conn.protocol().output().0,
        Control::new(1).try_window(4).expect("stream refund")
    );
    conn.consume(usize::MAX);
    Controls::assert_ack(&mut conn);
    let conn_old = conn.state().flow().recv_window().value();
    Session::new(&mut conn).assert_feed(Frame::new(1, b"x").try_padded(Boundary::More, 2));

    Wire::new(conn.protocol().output().0).assert_reset(Id::FIRST_CLIENT, ErrorCode::FlowControl);
    assert_eq!(conn.state().flow().recv_window().value(), conn_old - 4);
    assert!(
        matches!(Session::new(&mut conn).try_event().expect("decode input"), Some(Event::StreamReset {
        stream_id,
        error: ErrorCode::FlowControl,
        retired: None,
        validation: None,
    }) if stream_id.id() == Id::FIRST_CLIENT)
    );
    assert!(!conn.state().streams().get(Id::FIRST_CLIENT).is_some());
    assert!(conn.next_event().is_none());
}

#[test]
fn padding_overflows_conn() {
    let mut conn = Session::try_get(Config {
        local_settings: Settings {
            max_frame_size: Limit::MAX,
            ..Settings::DEFAULT
        },
        recv_window_target: 65_535,
        ..Config::default()
    })
    .expect("open GET stream");
    Session::new(&mut conn).assert_event();
    conn.consume(usize::MAX);
    let content = vec![0; 65_534];
    assert!(matches!(
        conn.ingress().ingest(
            &Frame::new(1, &content)
                .try_padded(Boundary::More, 1)
                .expect("protocol fixture")
        ),
        Err(Error::Receive(Receive::Stalled {
            available: 65_535,
            amount: 65_536,
        }))
    ));
    let _ = (conn.ingress().resume())
        .as_ref()
        .expect("test operation must succeed");
}
