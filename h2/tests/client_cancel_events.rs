pub mod common;

use common::{
    capacity::RETAINED_BODY,
    protocol::{
        Session,
        conn::{Control, Controls},
        session::{Frame, OK_RESPONSE, Wire},
    },
};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        config::{Config, capacity::Payload},
        event::Event,
        machine::Connection,
    },
    frame::{Ack, Block, numbers::ErrorCode},
};
use sark_http::field::metadata::block::Response;

#[test]
fn preserves_reset_reasons() {
    for error in [ErrorCode::EnhanceYourCalm, ErrorCode::InadequateSecurity] {
        let mut conn = Connection::<Response>::try_new().expect("client");
        Session::new(&mut conn).try_prime().expect("primed client");
        let id = Session::new(&mut conn).try_open().expect("request");
        let (key, _) = conn.state().streams().get(id).expect("request stream");
        Session::new(&mut conn)
            .try_feed(Control::new(id.into_u32()).try_reset(error))
            .expect("ingest reset");
        assert!(
            matches!(Session::new(&mut conn).try_event().expect("decode input"), Some(Event::StreamReset { stream_id: stream, error: actual, .. }
       ) if stream == key && actual == error)
        );

        let id = Session::new(&mut conn).try_open().expect("next request");
        let (key, _) = conn.state().streams().get(id).expect("next stream");
        conn.egress().try_cancel(key, error).expect("local reset");
        assert_eq!(
            Wire::new(conn.protocol().output().0)
                .try_reset()
                .expect("reset frame"),
            Some((id, error))
        );
    }
}

#[test]
fn cancels_closed_events() {
    for reset in [false, true] {
        let mut conn = Connection::<Response>::with_config(Config {
            stream_capacity: 1,
            payload_capacity: Payload::new(1, 4).expect("one DATA permit"),
            ..Config::default()
        })
        .expect("client");
        Session::new(&mut conn).try_prime().expect("primed client");
        let id = Session::new(&mut conn).try_open().expect("first request");
        let (old, _) = conn.state().streams().get(id).expect("first stream");
        Session::new(&mut conn)
            .try_feed(
                Frame::new(id.into_u32(), OK_RESPONSE).try_headers(Boundary::More, Block::End),
            )
            .expect("queue response");
        Session::new(&mut conn)
            .try_feed(Frame::new(id.into_u32(), &RETAINED_BODY).try_data(Boundary::More))
            .expect("queue sole DATA permit");
        Session::new(&mut conn)
            .try_drain()
            .expect("consume first response");
        let terminal = if reset {
            Control::new(id.into_u32())
                .try_reset(ErrorCode::Cancel)
                .expect("peer reset")
        } else {
            Frame::new(id.into_u32(), &[])
                .try_headers(Boundary::End, Block::End)
                .expect("response trailers")
        };
        let _ = conn
            .ingress()
            .ingest(&terminal)
            .expect("close native stream");
        assert!(
            matches!(
                Session::new(&mut conn).try_event().expect("decode input"),
                Some(Event::StreamReset { .. })
            ) == reset
        );
        assert!(!conn.state().streams().record_at(old).is_some());

        let id = Session::new(&mut conn)
            .try_open()
            .expect("reused stream slot");
        let (current, _) = conn.state().streams().get(id).expect("second stream");
        Session::new(&mut conn)
            .try_feed(Controls::new(Ack::Complete).try_settings(&[]))
            .expect("queue connection event");
        Session::new(&mut conn)
            .try_feed(
                Frame::new(id.into_u32(), OK_RESPONSE).try_headers(Boundary::More, Block::End),
            )
            .expect("queue unaffected response");
        assert_eq!(conn.egress().try_cancel(old, ErrorCode::Cancel), Err(old));
        conn.cancel(old, ErrorCode::Cancel);
        assert!(conn.state().streams().record_at(current).is_some());
        Session::new(&mut conn)
            .try_feed(Frame::new(id.into_u32(), &RETAINED_BODY).try_data(Boundary::More))
            .expect("cancelled DATA permit is reusable");
        assert!(matches!(
            Session::new(&mut conn).try_event().expect("decode input"),
            Some(Event::SettingsAck)
        ));
        assert!(
            matches!(Session::new(&mut conn).try_event().expect("decode input"), Some(Event::Head {
            stream_id,
            ..
        }) if stream_id == current)
        );
        assert!(
            matches!(Session::new(&mut conn).try_event().expect("decode input"), Some(Event::Data { stream_id, .. }) if stream_id == current)
        );
        assert!(conn.next_event().is_none());
    }
}
