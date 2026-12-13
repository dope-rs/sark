use common::{
    hpack::{Fields, GET},
    protocol::{
        Session,
        conn::Controls,
        session::{Frame, Wire},
    },
};
use sark_h2::{
    conn::event::Event,
    frame::numbers::{Limit, Type},
};
pub mod common;

use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        Error,
        config::{Config, Settings},
        machine::Connection,
    },
    flow::Receive,
    frame,
    frame::{Block, layout::Header, numbers::ErrorCode},
    stream,
    stream::Id,
};
use sark_http::field::metadata::block::Plan;
use sark_http::field::metadata::map::record::Entry;

#[test]
fn data_emits_updates() {
    let mut conn = Session::try_get(Config {
        local_settings: Settings {
            initial_window_size: 20_000,
            ..Settings::DEFAULT
        },
        recv_window_target: 20_000,
        ..Config::default()
    })
    .expect("open GET stream");
    Session::new(&mut conn)
        .try_next()
        .expect("decode input")
        .expect("pending result")
        .discard();
    conn.consume(usize::MAX);

    let payload = b"hello world!";
    Session::new(&mut conn).assert_feed(Frame::new(1, payload).try_data(Boundary::More));
    let Some(Event::Data {
        stream_id: id,
        data,
        boundary: end,
    }) = Session::new(&mut conn).try_event().expect("decode input")
    else {
        panic!("expected DATA")
    };
    assert!((id) == (Id::FIRST_CLIENT));
    assert!(data.chunks().flatten().eq(payload.iter()));
    assert!(matches!(end, Boundary::More));

    let count_wu = |out: &[u8]| {
        let mut pos = 0;
        let mut wu = 0;
        while pos < out.len() {
            let h = (Header::parse(&out[pos..])).expect("captured frame has a complete header");
            if h.kind == Type::WindowUpdate {
                wu += 1;
            }
            pos += 9 + h.length.into_usize();
        }
        wu
    };

    assert_eq!(count_wu(conn.protocol().output().0), 0);
    conn.consume(usize::MAX);

    let chunk = vec![0u8; 12_000];
    Session::new(&mut conn).assert_feed(Frame::new(1, &chunk).try_data(Boundary::More));
    Session::new(&mut conn)
        .try_next()
        .expect("decode input")
        .expect("pending result")
        .discard();
    assert_eq!(count_wu(conn.protocol().output().0), 2);
}

#[test]
fn handshake_expands_window() {
    let conn = Connection::<Plan>::try_new().expect("server fixture");
    let target = conn.state().flow().recv_window().available() as u32;
    let inc = (Wire::new(conn.protocol().output().0)
        .try_window()
        .expect("complete outbound frames"))
    .expect("handshake emits a connection WINDOW_UPDATE");
    assert!(inc > 0);
    assert_eq!(inc, target - 65_535);
}

#[test]
fn upload_replenishes() {
    let mut conn = (Connection::<Plan>::with_config(Config {
        local_settings: Settings {
            initial_window_size: 40_000,
            ..Settings::DEFAULT
        },
        recv_window_target: 40_000,
        ..Config::default()
    }))
    .expect("connection settings must fit");
    Session::new(&mut conn)
        .try_prime()
        .expect("protocol fixture");

    let block = Fields::new(&[
        Entry::new(b":method", b"POST"),
        Entry::new(b":scheme", b"http"),
        Entry::new(b":path", b"/"),
        Entry::new(b":authority", b"x"),
    ])
    .try_encode()
    .expect("protocol fixture");
    Session::new(&mut conn)
        .assert_feed(Frame::new(1, &block).try_headers(Boundary::More, Block::End));
    Session::new(&mut conn).assert_event();
    conn.consume(usize::MAX);

    let mut read = 0usize;
    for _ in 0..20 {
        let chunk = vec![7u8; 10_000];
        Session::new(&mut conn).assert_feed(Frame::new(1, &chunk).try_data(Boundary::More));
        while let Some(ev) = Session::new(&mut conn).try_event().expect("decode input") {
            if let Event::Data { data, .. } = ev {
                read += data.len();
            }
        }
    }
    assert_eq!(read, 200_000);
    assert!(
        Wire::new(conn.protocol().output().0)
            .try_window()
            .expect("complete outbound frames")
            .is_some()
    );
}

#[test]
fn data_closes_remote() {
    use sark_h2::flow::Window;

    for (initial, target, payload) in [
        (
            Settings::DEFAULT.initial_window_size,
            Config::default().recv_window_target,
            b"x".as_slice(),
        ),
        (0, 0, b"".as_slice()),
        (0, 65_535, b"x".as_slice()),
        (Window::MAX as u32, Window::MAX as u32, b"x".as_slice()),
    ] {
        let mut conn = Session::try_get(Config {
            local_settings: Settings {
                initial_window_size: initial,
                ..Settings::DEFAULT
            },
            recv_window_target: target,
            ..Config::default()
        })
        .expect("open GET stream");
        Session::new(&mut conn).assert_event();
        let before = conn.state().flow().recv_window().value();
        Session::new(&mut conn)
            .try_feed(Frame::new(1, payload).try_data(Boundary::End))
            .expect("final DATA");
        Session::new(&mut conn).assert_event();
        let entry = conn.state().streams().get(Id::FIRST_CLIENT);
        assert!(entry.map(|(_, value)| value.state()) == Some(stream::State::HalfClosedRemote));
        assert!(conn.state().flow().recv_window() == Window::with(before - payload.len() as i32));
        assert!(
            entry.map(|(_, value)| value.recv_window())
                == Some(Window::with((initial as i32 - payload.len() as i32).max(0)))
        );
    }
}

#[test]
fn rejects_recv_overflow() {
    let mut local = Settings::DEFAULT;
    local.max_frame_size = Limit::MAX;
    let mut conn = Session::try_get(Config {
        local_settings: local,
        recv_window_target: 65_535,
        ..Config::default()
    })
    .expect("open GET stream");
    Session::new(&mut conn).assert_event();
    conn.consume(usize::MAX);

    let huge = vec![0u8; 65_536];
    assert!(matches!(
        conn.ingress().ingest(
            &Frame::new(1, &huge)
                .try_data(Boundary::More)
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

#[test]
fn unacked_remaining() {
    let mut conn = Session::try_get(Config {
        local_settings: Settings {
            initial_window_size: 4,
            max_frame_size: Limit::MAX,
            ..Settings::DEFAULT
        },
        ..Config::default()
    })
    .expect("open GET stream");
    Session::new(&mut conn).assert_event();
    Session::new(&mut conn).assert_feed(Frame::new(1, b"x").try_data(Boundary::More));
    Session::new(&mut conn).assert_event();
    assert_eq!(conn.protocol().queued(), 0);
    let bytes = vec![0; 65_535];
    Session::new(&mut conn).assert_feed(Frame::new(1, &bytes).try_data(Boundary::More));
    Wire::new(conn.protocol().output().0).assert_reset(Id::FIRST_CLIENT, ErrorCode::FlowControl);
}

#[test]
fn backpressure_keeps_flow() {
    let mut conn = Session::try_get(Config {
        local_settings: Settings {
            initial_window_size: 1,
            ..Settings::DEFAULT
        },
        recv_window_target: 65_535,
        outbound_capacity: 63,
        ..Config::default()
    })
    .expect("open GET stream");
    Session::new(&mut conn).assert_event();
    Controls::assert_ack(&mut conn);
    conn.consume(usize::MAX);
    for opaque in 0..3 {
        (conn.ping([opaque; 8]))
            .as_ref()
            .expect("test operation must succeed");
    }
    let conn_old = conn.state().flow().recv_window();
    let flow_old = (conn
        .state()
        .streams()
        .get(Id::FIRST_CLIENT)
        .map(|(_, value)| value.recv_window()))
    .expect("the open stream has receive credit");
    let frame = Frame::new(1, &[])
        .try_padded(Boundary::More, 1)
        .expect("protocol fixture");

    let error = conn.ingress().ingest(&frame);
    assert!(
        error
            .as_ref()
            .is_err_and(|error| matches!(error, Error::OutputAppend(cause)
        if cause.into_parts().0.get() == 13 && cause.into_parts().1 == 12)),
        "the stream reset needs thirteen free output bytes"
    );
    assert!((conn.state().flow().recv_window()) == (conn_old));
    let entry = conn.state().streams().get(Id::FIRST_CLIENT);
    assert!((entry.map(|(_, value)| value.recv_window())) == (Some(flow_old)));
    assert!(entry.is_some());
    conn.consume(usize::MAX);
    let _ = (conn.ingress().resume())
        .as_ref()
        .expect("test operation must succeed");
    assert_eq!(
        conn.state().flow().recv_window().value(),
        conn_old.value() - 2
    );
    assert!(
        matches!(Session::new(&mut conn).try_event().expect("decode input"), Some(Event::StreamReset {
    stream_id: stream, error: ErrorCode::FlowControl, ..
    }) if stream.id() == Id::FIRST_CLIENT)
    );
    assert!(!conn.state().streams().get(Id::FIRST_CLIENT).is_some());
    Wire::new(conn.protocol().output().0).assert_reset(Id::FIRST_CLIENT, ErrorCode::FlowControl);
    assert!(conn.next_event().is_none());
}

#[test]
fn rejects_large_frame() {
    let mut conn = Session::<Plan>::try_connect().expect("protocol fixture");

    let bytes = [0, 0x40, 1, 0, 0, 0, 0, 0, 1];
    assert!(matches!(
        conn.ingress().ingest(&bytes),
        Err(Error::FrameLimit { kind, actual, limit })
            if (kind, actual, limit) == (0, 16_385, 16_384)
    ));
}

#[test]
fn refuses_stream_over_cap() {
    let mut local = Settings::DEFAULT;
    local.max_concurrent_streams = Some(3);
    let mut conn = (Connection::<Plan>::with_config(Config {
        local_settings: local,
        recv_window_target: 65_535,
        ..Config::default()
    }))
    .expect("connection settings must fit");
    Session::new(&mut conn)
        .try_prime()
        .expect("protocol fixture");

    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    Session::new(&mut conn)
        .assert_feed(Frame::new(1, &block).try_headers(Boundary::More, Block::End));
    Session::new(&mut conn).assert_event();
    Session::new(&mut conn)
        .assert_feed(Frame::new(3, &block).try_headers(Boundary::More, Block::End));
    Session::new(&mut conn).assert_event();
    Session::new(&mut conn)
        .assert_feed(Frame::new(5, &block).try_headers(Boundary::More, Block::End));
    Session::new(&mut conn).assert_event();
    assert_eq!(conn.state().streams().active_len(), 3);

    conn.consume(usize::MAX);
    Session::new(&mut conn)
        .assert_feed(Frame::new(7, &block).try_headers(Boundary::More, Block::End));
    assert!(conn.next_event().is_none());
    let out = conn.protocol().output().0;
    let h = (Header::parse(out)).expect("captured frame has a complete header");
    assert!((h.kind) == (frame::numbers::Type::RstStream));
    assert!((h.stream_id) == (Id::new(7).expect("fixture domain")));
    let payload = &out[9..9 + 4];
    let err = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
    assert_eq!(err, ErrorCode::RefusedStream as u32);
    assert_eq!(conn.state().streams().active_len(), 3);
}
