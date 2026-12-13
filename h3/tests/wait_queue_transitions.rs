use crate::common::{
    conn::{build::Fields as _, next_event},
    message::{Frame as _, promise::Authority},
};
use sark_http::field::metadata::block;

pub mod common;

use dope_quic::{errors::Code, wire::stream::Id};
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{Connection, event::Event, io::Receive, options},
    frame::TYPE_HEADERS,
};

#[test]
fn waiter_removal() {
    let mut config = options::Config::default();
    config.ingress.event_capacity = 1;
    config.streams.capacity = 3;
    let mut conn = Connection::<_, _, block::Plan>::with_config(config).expect("connection");
    let first = Id::ZERO;
    let middle = Id::new(12).expect("stream");
    let second = Id::new(4).expect("stream");
    let reused = Id::new(16).expect("stream");
    assert!(
        Receive::new(&mut conn)
            .stop(Id::new(8).expect("stream"), None, Code::from_u16(0))
            .is_ok()
    );
    let block = Authority.try_block().expect("request");
    for id in [first, middle, second] {
        let wire = (&block).try_frame(TYPE_HEADERS).expect("frame");
        Receive::new(&mut conn)
            .append(id, wire, Boundary::End)
            .expect("park");
    }
    let _ = conn.events().poll_token().expect("clear event");
    Receive::new(&mut conn)
        .reset(middle, None, Code::ZERO)
        .expect("remove middle waiter");
    let wire = (&block).try_frame(TYPE_HEADERS).expect("frame");
    Receive::new(&mut conn)
        .append(reused, wire, Boundary::End)
        .expect("reuse while event full");
    assert!(matches!(next_event(&mut conn).expect("middle reset"),
        Some(Event::Reset { stream_id: id, .. }) if id == middle.into()));
    assert!(
        Receive::new(&mut conn)
            .reset(first, None, Code::from_u16(0))
            .is_ok()
    );
    let _ = conn.events().poll_token().expect("clear reset");
    assert!(matches!(next_event(&mut conn).expect("ready"),
        Some(Event::Headers { message, .. }) if message.stream_id() == second.into()));
    assert!(matches!(next_event(&mut conn).expect("reused"),
        Some(Event::Headers { message, .. }) if message.stream_id() == reused.into()));
    assert!(next_event(&mut conn).expect("no stale waiter").is_none());
}
