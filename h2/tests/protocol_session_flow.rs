use common::{
    hpack::{Fields, GET},
    protocol::{
        Session,
        session::{Frame, Wire},
    },
};
use sark_h2::{
    conn::event::Event,
    frame::numbers::{Limit, Type},
};
use std::ptr;
pub mod common;

use sark_core::manifold::stream::Boundary;
use sark_h2::{
    ServerRole,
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
use sark_http::field::metadata::map::record::Entry;

#[test]
fn data_emits_updates() {
    let mut conn = (Connection::<ServerRole>::with_config(Config {
        local_settings: Settings {
            initial_window_size: 20_000,
            ..Settings::DEFAULT
        },
        recv_window_target: 20_000,
        ..Config::default()
    }))
    .expect("connection settings must fit");
    Session::new(&mut conn)
        .try_prime()
        .expect("protocol fixture");
    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    let _ = (conn.ingress().ingest(
        &Frame::new(1, &block)
            .try_headers(Boundary::More, Block::End)
            .expect("protocol fixture"),
    ))
    .as_ref()
    .expect("test operation must succeed");
    Session::new(&mut conn)
        .try_next()
        .expect("decode input")
        .expect("pending result")
        .discard();
    conn.transfer().drain(usize::MAX);

    let payload = b"hello world!";
    let _ = (conn.ingress().ingest(
        &Frame::new(1, payload)
            .try_data(Boundary::More)
            .expect("protocol fixture"),
    ))
    .as_ref()
    .expect("test operation must succeed");
    let mut ready = Session::new(&mut conn)
        .try_next()
        .expect("decode input")
        .expect("DATA");
    let (id, data, end) = match unsafe { ready.get_mut() } {
        Event::Data {
            stream_id: sid,
            data,
            boundary,
        } => (*sid, unsafe { ptr::read(data) }, *boundary),
        _ => panic!("expected DATA"),
    };
    unsafe { ready.finish::<false>(matches!(end, Boundary::End).then_some(id)) };
    assert!((id) == (Id::new(1).expect("fixture domain")));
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

    assert_eq!(count_wu(conn.output().0), 0);
    conn.transfer().drain(usize::MAX);

    let chunk = vec![0u8; 12_000];
    let _ = (conn.ingress().ingest(
        &Frame::new(1, &chunk)
            .try_data(Boundary::More)
            .expect("protocol fixture"),
    ))
    .as_ref()
    .expect("test operation must succeed");
    Session::new(&mut conn)
        .try_next()
        .expect("decode input")
        .expect("pending result")
        .discard();
    assert_eq!(count_wu(conn.output().0), 2);
}

#[test]
fn handshake_expands_window() {
    let conn = Connection::<ServerRole>::try_new().expect("server fixture");
    let target = conn.status().flow().recv_window().available() as u32;
    let inc = (Wire::new(conn.output().0)
        .try_window()
        .expect("complete outbound frames"))
    .expect("handshake emits a connection WINDOW_UPDATE");
    assert!(inc > 0);
    assert_eq!(inc, target - 65_535);
}

#[test]
fn upload_replenishes() {
    let mut conn = (Connection::<ServerRole>::with_config(Config {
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
    let _ = (conn.ingress().ingest(
        &Frame::new(1, &block)
            .try_headers(Boundary::More, Block::End)
            .expect("protocol fixture"),
    ))
    .as_ref()
    .expect("test operation must succeed");
    assert!(
        Session::new(&mut conn)
            .try_event()
            .expect("decode input")
            .is_some()
    );
    conn.transfer().drain(usize::MAX);

    let mut read = 0usize;
    for _ in 0..20 {
        let chunk = vec![7u8; 10_000];
        let _ = (conn.ingress().ingest(
            &Frame::new(1, &chunk)
                .try_data(Boundary::More)
                .expect("protocol fixture"),
        ))
        .as_ref()
        .expect("test operation must succeed");
        while let Some(ev) = Session::new(&mut conn).try_event().expect("decode input") {
            if let Event::Data { data, .. } = ev {
                read += data.len();
            }
        }
    }
    assert_eq!(read, 200_000);
    assert!(
        Wire::new(conn.output().0)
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
        (Window::MAX as u32, Window::MAX as u32, b"x".as_slice()),
    ] {
        let mut conn = Connection::<ServerRole>::with_config(Config {
            local_settings: Settings {
                initial_window_size: initial,
                ..Settings::DEFAULT
            },
            recv_window_target: target,
            ..Config::default()
        })
        .expect("server fixture");
        Session::new(&mut conn)
            .try_prime()
            .expect("protocol fixture");
        let block = Fields::new(&GET).try_encode().expect("protocol fixture");
        let _ = conn
            .ingress()
            .ingest(
                &Frame::new(1, &block)
                    .try_headers(Boundary::More, Block::End)
                    .expect("protocol fixture"),
            )
            .expect("request head");
        assert!(
            Session::new(&mut conn)
                .try_event()
                .expect("decode input")
                .is_some()
        );
        let before = conn.status().flow().recv_window().value();
        let _ = conn
            .ingress()
            .ingest(
                &Frame::new(1, payload)
                    .try_data(Boundary::End)
                    .expect("protocol fixture"),
            )
            .expect("final DATA");
        assert!(
            Session::new(&mut conn)
                .try_event()
                .expect("decode input")
                .is_some()
        );
        let entry = conn.status().streams().get(Id::FIRST_CLIENT);
        assert!(entry.map(|(_, value)| value.state()) == Some(stream::State::HalfClosedRemote));
        assert!(conn.status().flow().recv_window() == Window::with(before - payload.len() as i32));
        assert!(
            entry.map(|(_, value)| value.recv_window())
                == Some(Window::with(initial as i32 - payload.len() as i32))
        );
    }
}

#[test]
fn rejects_recv_overflow() {
    let mut local = Settings::DEFAULT;
    local.max_frame_size = Limit::MAX;
    let mut conn = (Connection::<ServerRole>::with_config(Config {
        local_settings: local,
        recv_window_target: 65_535,
        ..Config::default()
    }))
    .expect("connection settings must fit");
    Session::new(&mut conn)
        .try_prime()
        .expect("protocol fixture");

    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    let _ = (conn.ingress().ingest(
        &Frame::new(1, &block)
            .try_headers(Boundary::More, Block::End)
            .expect("protocol fixture"),
    ))
    .as_ref()
    .expect("test operation must succeed");
    assert!(
        Session::new(&mut conn)
            .try_event()
            .expect("decode input")
            .is_some()
    );
    conn.transfer().drain(usize::MAX);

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
fn backpressure_keeps_flow() {
    let mut conn = (Connection::<ServerRole>::with_config(Config {
        local_settings: Settings {
            initial_window_size: 1,
            ..Settings::DEFAULT
        },
        recv_window_target: 65_535,
        outbound_capacity: 63,
        ..Config::default()
    }))
    .expect("connection settings must fit");
    Session::new(&mut conn)
        .try_prime()
        .expect("protocol fixture");
    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    let _ = (conn.ingress().ingest(
        &Frame::new(1, &block)
            .try_headers(Boundary::More, Block::End)
            .expect("protocol fixture"),
    ))
    .as_ref()
    .expect("test operation must succeed");
    assert!(
        Session::new(&mut conn)
            .try_event()
            .expect("decode input")
            .is_some()
    );
    conn.transfer().drain(usize::MAX);
    for opaque in 0..3 {
        (conn.control().ping([opaque; 8]))
            .as_ref()
            .expect("test operation must succeed");
    }
    let conn_old = conn.status().flow().recv_window();
    let flow_old = (conn
        .status()
        .streams()
        .get(Id::new(1).expect("fixture domain"))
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
    assert!((conn.status().flow().recv_window()) == (conn_old));
    let entry = conn
        .status()
        .streams()
        .get(Id::new(1).expect("fixture domain"));
    assert!((entry.map(|(_, value)| value.recv_window())) == (Some(flow_old)));
    assert!(entry.is_some());
    conn.transfer().drain(usize::MAX);
    let _ = (conn.ingress().resume())
        .as_ref()
        .expect("test operation must succeed");
    assert_eq!(
        conn.status().flow().recv_window().value(),
        conn_old.value() - 2
    );
    assert!(
        matches!(Session::new(&mut conn).try_event().expect("decode input"), Some(Event::StreamReset {
    stream_id: stream, error: ErrorCode::FlowControl, ..
    }) if stream.id() == Id::FIRST_CLIENT)
    );
    assert!(
        !conn
            .status()
            .streams()
            .get(Id::new(1).expect("fixture domain"))
            .is_some()
    );
    assert!(
        (Wire::new(conn.output().0)
            .try_reset()
            .expect("protocol fixture"))
            == (Some((Id::new(1).expect("fixture domain"), ErrorCode::FlowControl)))
    );
    assert!(conn.next().is_none());
}

#[test]
fn rejects_large_frame() {
    let mut conn = Session::<ServerRole>::try_connect().expect("protocol fixture");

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
    let mut conn = (Connection::<ServerRole>::with_config(Config {
        local_settings: local,
        recv_window_target: 65_535,
        ..Config::default()
    }))
    .expect("connection settings must fit");
    Session::new(&mut conn)
        .try_prime()
        .expect("protocol fixture");

    let block = Fields::new(&GET).try_encode().expect("protocol fixture");
    let _ = (conn.ingress().ingest(
        &Frame::new(1, &block)
            .try_headers(Boundary::More, Block::End)
            .expect("protocol fixture"),
    ))
    .as_ref()
    .expect("test operation must succeed");
    assert!(
        Session::new(&mut conn)
            .try_event()
            .expect("decode input")
            .is_some()
    );
    let _ = (conn.ingress().ingest(
        &Frame::new(3, &block)
            .try_headers(Boundary::More, Block::End)
            .expect("protocol fixture"),
    ))
    .as_ref()
    .expect("test operation must succeed");
    assert!(
        Session::new(&mut conn)
            .try_event()
            .expect("decode input")
            .is_some()
    );
    let _ = (conn.ingress().ingest(
        &Frame::new(5, &block)
            .try_headers(Boundary::More, Block::End)
            .expect("protocol fixture"),
    ))
    .as_ref()
    .expect("test operation must succeed");
    assert!(
        Session::new(&mut conn)
            .try_event()
            .expect("decode input")
            .is_some()
    );
    assert_eq!(conn.status().streams().active_len(), 3);

    conn.transfer().drain(usize::MAX);
    let _ = (conn.ingress().ingest(
        &Frame::new(7, &block)
            .try_headers(Boundary::More, Block::End)
            .expect("protocol fixture"),
    ))
    .as_ref()
    .expect("test operation must succeed");
    assert!(conn.next().is_none());
    let out = conn.output().0;
    let h = (Header::parse(out)).expect("captured frame has a complete header");
    assert!((h.kind) == (frame::numbers::Type::RstStream));
    assert!((h.stream_id) == (Id::new(7).expect("fixture domain")));
    let payload = &out[9..9 + 4];
    let err = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
    assert_eq!(err, ErrorCode::RefusedStream as u32);
    assert_eq!(conn.status().streams().active_len(), 3);
}
