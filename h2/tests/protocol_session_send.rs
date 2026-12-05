use common::{
    hpack::{Fields, GET},
    protocol::{
        Session,
        conn::{Control, Controls},
        session::{Authority, Frame},
    },
};
use sark_http::field;
use std::ops::ControlFlow;

use crate::common::headers::entry;

pub mod common;

use sark_core::manifold::stream::Boundary;
use sark_h2::{
    ClientRole, ServerRole,
    conn::{DataBlock, Error, config::Config, machine::Connection},
    frame,
    frame::{Ack, numbers::SettingId},
    stream,
    stream::Id,
};

#[test]
fn bad_data_keeps_credit() {
    let mut conn = Session::<ClientRole, Authority>::try_connect().expect("protocol fixture");
    let id = conn
        .streams()
        .headers()
        .request(
            [
                field::literal!(entry(b":method", b"POST")),
                field::literal!(entry(b":scheme", b"http")),
                field::literal!(entry(b":path", b"/")),
            ],
            Boundary::End,
        )
        .expect("protocol scenario precondition");
    conn.transfer().drain(usize::MAX);
    let conn_old = conn.status().flow().send_window();
    let flow_old = conn
        .status()
        .streams()
        .get(id)
        .map(|(_, value)| value.send_window())
        .expect("protocol scenario precondition");

    assert!(
        conn.streams().try_send(id, b"rejected", Boundary::More)
            == Err(Error::Transition(
                id,
                stream::Error::StreamClosed {
                    state: stream::State::HalfClosedLocal,
                    event: stream::Event::Data {
                        boundary: Boundary::More,
                    },
                    side: stream::Side::Local,
                },
            ))
    );
    assert!(conn.output().0.is_empty());
    assert!((conn.status().flow().send_window()) == (conn_old));
    let entry = conn.status().streams().get(id);
    assert!((entry.map(|(_, value)| value.send_window())) == (Some(flow_old)));
    assert!((entry.map(|(_, value)| value.state())) == (Some(stream::State::HalfClosedLocal)));
}

#[test]
fn stalled_data_chunks() {
    let mut conn = Connection::<ClientRole>::with_config(Config {
        outbound_capacity: 16_393,
        ..Config::default()
    })
    .expect("one full DATA frame fits");
    Session::new(&mut conn)
        .try_prime()
        .expect("protocol fixture");

    let id = conn
        .streams()
        .headers()
        .request(
            [field::literal!(entry(b":method", b"POST"))],
            Boundary::More,
        )
        .expect("protocol scenario precondition");
    conn.transfer().drain(usize::MAX);

    let to_send = vec![1u8; 80_000];
    let n1 = conn
        .streams()
        .try_send(id, &to_send, Boundary::More)
        .expect("protocol scenario precondition");
    let n1 = match n1 {
        ControlFlow::Continue(n) => Some(n),
        _ => None,
    }
    .expect("first DATA makes progress");
    assert_eq!(n1, 16_384);
    let output = conn.queued();
    let credit = conn.status().flow().send_window();
    let entry = conn.status().streams().get(id);
    let flow = entry.map(|(_, value)| value.send_window());
    let state = entry.map(|(_, value)| value.state());

    assert!(matches!(
        conn.streams()
            .try_send(id, &to_send[n1..], Boundary::More)
            .expect("stalled stream remains writable"),
        ControlFlow::Break(DataBlock::Egress)
    ));
    assert!(matches!(
        conn.streams()
            .try_send(id, &to_send, Boundary::More)
            .expect("stalled stream remains writable"),
        ControlFlow::Break(DataBlock::Egress)
    ));
    assert_eq!(conn.queued(), output);
    assert!((conn.status().flow().send_window()) == (credit));
    let entry = conn.status().streams().get(id);
    assert!((entry.map(|(_, value)| value.send_window())) == (flow));
    assert!((entry.map(|(_, value)| value.state())) == (state));

    conn.transfer().drain(usize::MAX);
    assert!(matches!(
        conn.streams()
            .try_send(id, &to_send[n1..], Boundary::More)
            .expect("drained output admits another DATA frame"),
        ControlFlow::Continue(16_384)
    ));
}

#[test]
fn window_resumes_data() {
    let mut conn = Session::<ClientRole, Authority>::try_connect().expect("protocol fixture");

    let id = conn
        .streams()
        .headers()
        .request(
            [field::literal!(entry(b":method", b"POST"))],
            Boundary::More,
        )
        .expect("protocol scenario precondition");
    conn.transfer().drain(usize::MAX);

    let mut sent = 0;
    let buf = vec![7u8; 65_536];
    loop {
        let n = conn
            .streams()
            .try_send(id, &buf[sent..], Boundary::More)
            .expect("protocol scenario precondition");
        match n {
            ControlFlow::Continue(n) => {
                assert!(n > 0);
                sent += n;
                conn.transfer().drain(usize::MAX);
            }
            blocked => {
                assert!(matches!(
                    blocked,
                    ControlFlow::Break(DataBlock::ConnectionFlow)
                ));
                break;
            }
        }
    }
    assert_eq!(sent, 65_535);

    for stream in [0, id.into_u32()] {
        let update = Control::new(stream).try_window(1).expect("window update");
        let _ = conn.ingress().ingest(&update).expect("window accepted");
    }
    assert!(matches!(
        conn.streams().try_send(id, &buf[sent..], Boundary::More),
        Ok(ControlFlow::Continue(1))
    ));
    conn.transfer().drain(usize::MAX);
    assert_eq!(conn.status().flow().send_window().value(), 0);
    let (_, stream) = conn.status().streams().get(id).expect("open stream");
    assert_eq!(stream.send_window().value(), 0);

    assert!(matches!(
        conn.streams().try_send(id, b"", Boundary::End),
        Ok(ControlFlow::Continue(0))
    ));
    let end = Frame::new(id.into_u32(), b"")
        .try_data(Boundary::End)
        .expect("empty DATA with END_STREAM");
    let (head, tail) = conn.output();
    assert!(head.iter().chain(tail).eq(&end));
}

#[test]
fn settings_adjust_window() {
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
            &Frame::new(3, &block)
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

    let streams = conn.status().streams();
    let s1_old = streams
        .get(Id::new(1).expect("fixture domain"))
        .map(|(_, value)| value.send_window())
        .expect("protocol scenario precondition")
        .value();
    let s3_old = streams
        .get(Id::new(3).expect("fixture domain"))
        .map(|(_, value)| value.send_window())
        .expect("protocol scenario precondition")
        .value();

    let peer = Controls::new(Ack::Required)
        .try_settings(&[(SettingId::InitialWindowSize as u16, 100_000)])
        .expect("protocol fixture");
    let _ = conn
        .ingress()
        .ingest(&peer)
        .expect("protocol scenario precondition");

    let delta = 100_000i32 - 65_535;
    let streams = conn.status().streams();
    assert_eq!(
        streams
            .get(Id::new(1).expect("fixture domain"))
            .map(|(_, value)| value.send_window())
            .expect("protocol scenario precondition")
            .value(),
        s1_old + delta
    );
    assert_eq!(
        streams
            .get(Id::new(3).expect("fixture domain"))
            .map(|(_, value)| value.send_window())
            .expect("protocol scenario precondition")
            .value(),
        s3_old + delta
    );
}
