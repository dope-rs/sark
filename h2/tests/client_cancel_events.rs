pub mod common;

use common::{
    capacity::RETAINED_BODY,
    headers::GET,
    protocol::{
        Session,
        conn::{Control, Controls},
        session::{Frame, OK_RESPONSE, Wire},
    },
};
use o3::buffer::pool::Pool;
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        Admission, Error,
        config::{Config, capacity::Payload},
        event::Event,
        machine::Connection,
    },
    frame::{Ack, Block, HEADER_LEN, numbers::ErrorCode},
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
        Wire::new(conn.protocol().output().0).assert_reset(id, error);
    }
}

#[test]
fn cancels_closed_events() {
    let pool = Pool::try_new(1, HEADER_LEN + RETAINED_BODY.len()).expect("one DATA owner");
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
        let frame = Frame::new(id.into_u32(), &RETAINED_BODY)
            .try_data(Boundary::More)
            .expect("DATA frame");
        let mut owner = pool.acquire().expect("free DATA owner");
        owner.try_append(&frame).expect("frame fits").commit();
        let _ = conn
            .ingress()
            .ingest(owner.freeze().into_shared())
            .expect("reusable DATA permit");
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
        let data = Session::new(&mut conn)
            .try_next()
            .expect("decode DATA")
            .expect("pending DATA");
        assert!(matches!(data.get(), Event::Data { stream_id, .. } if *stream_id == current));
        conn.cancel(old, ErrorCode::Cancel);
        assert_eq!(pool.available(), 0);
        assert!(conn.state().streams().record_at(current).is_some());
        conn.cancel(current, ErrorCode::Cancel);
        assert!(conn.next_event().is_none());
        assert_eq!(pool.available(), 1);
    }
}

#[test]
fn waits_for_reset_commit() {
    let mut conn = Connection::<Response>::with_config(Config {
        stream_capacity: 1,
        outbound_capacity: 85,
        ..Config::default()
    })
    .expect("one stream");
    Session::new(&mut conn).try_prime().expect("primed client");
    let old = conn
        .egress()
        .request_key(GET, Boundary::End)
        .expect("first");
    conn.cancel(old, ErrorCode::Cancel);
    let key = conn
        .egress()
        .request_key(GET, Boundary::End)
        .expect("second");
    conn.consume(usize::MAX);
    for n in 0..5 {
        conn.ping([n; 8]).expect("fill output");
    }
    let late = Frame::new(old.id().into_u32(), OK_RESPONSE)
        .try_headers(Boundary::End, Block::End)
        .expect("late response");
    assert!(
        conn.ingress()
            .ingest(&late)
            .is_err_and(|error| error.is_pressure())
    );
    conn.cancel(key, ErrorCode::Cancel);
    conn.consume(HEADER_LEN + 3);
    assert!(matches!(
        conn.egress().request_key(GET, Boundary::End),
        Err(Error::Admission(Admission::Full { used, limit: 1, .. })) if used.get() == 1
    ));
    conn.consume(usize::MAX);
    assert_eq!(conn.protocol().queued(), HEADER_LEN + 4);
    Wire::new(conn.protocol().output().0).assert_reset(key.id(), ErrorCode::Cancel);
    let next = conn
        .egress()
        .request_key(GET, Boundary::End)
        .expect("third");
    assert_eq!(next.id().into_u32(), key.id().into_u32() + 2);
}
