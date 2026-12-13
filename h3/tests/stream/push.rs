use sark_core::http::field::metadata::block;
use std::cell::Cell;

use crate::common::{
    conn::next_event,
    field::{Switching, entry},
    message::promise::Authority,
    stream::Stream as _,
};

use dope_quic::wire::stream::Id;
use sark_core::literal;
use sark_core::manifold::stream::Boundary;
use sark_h3::conn::{
    Connection, Error,
    event::{Event, Role},
    io::{Receive, Send},
    options, push,
};

#[test]
fn push_grant_commit() {
    let mut conn = Connection::<_, _, block::Response>::new().expect("connection");
    assert!(matches!(
        Send::new(&mut conn).max_push(1),
        Err(Error::ControlMissing)
    ));
    assert!(matches!(
        Send::new(&mut conn).cancel(0),
        Err(Error::Push(push::Error::Unpermitted { maximum: None, .. }))
    ));
    conn.allow_push(Role::Client, 1).expect("grant");
    Send::new(&mut conn)
        .cancel(1)
        .expect("cancel before promise");
    assert!(matches!(
        Send::new(&mut conn).max_push(0),
        Err(Error::PushIdOrder {
            previous: 1,
            actual: 0
        })
    ));
    assert!(matches!(
        Send::new(&mut conn).cancel(2),
        Err(Error::Push(push::Error::Unpermitted {
            maximum: Some(1),
            ..
        }))
    ));
}

#[test]
fn push_history() {
    let mut count = options::Config::default();
    count.streams.capacity = 1;
    let mut bytes = options::Config::default();
    bytes.egress.resident_bytes = 512;
    for (config, denied) in [(count, 1), (bytes, 2)] {
        let mut conn = Connection::<_, _, block::Plan>::with_config(config).expect("connection");
        conn.allow_push(Role::Server, 2).expect("grant");
        if denied == 1 {
            conn.control()
                .open(Id::new(3).expect("control"))
                .expect("control");
            assert_eq!(
                Send::new(&mut conn).cancel(0),
                Err(Error::Push(push::Error::Unknown { push_id: 0 }))
            );
        }
        for id in 0..denied {
            conn.promise(id).expect("retained promise");
            while conn.events().poll_write().expect("write").is_some() {}
        }
        if denied == 1 {
            Send::new(&mut conn).cancel(0).expect("retained identity");
            conn.promise(0).expect("duplicate identity");
        }
        let before = conn.wire_len();
        match (denied, conn.promise(denied)) {
            (
                1,
                Err(Error::Push(push::Error::Capacity {
                    push_id: 1,
                    capacity: 1,
                })),
            ) => {}
            (
                2,
                Err(Error::Push(push::Error::Storage {
                    retained,
                    additional: extra,
                    limit: 512,
                })),
            ) => assert!(retained <= 512 && retained + extra > 512),
            result => panic!("unexpected push result {result:?}"),
        }
        assert_eq!(conn.wire_len(), before);
        assert_eq!(
            Send::new(&mut conn).cancel(denied),
            Err(Error::Push(push::Error::Unknown { push_id: denied }))
        );
        if denied == 2 {
            conn.promise(0)
                .expect("existing history survives storage rejection");
        }
    }
}

#[test]
fn promise_source_once() {
    let mut conn = Connection::<_, _, block::Plan>::new().expect("connection");
    conn.allow_push(Role::Server, 0).expect("grant");
    let source = Switching {
        calls: Cell::new(0),
        first: (Authority, [literal!(entry(b"x-tag", b"original"))]),
        next: (Authority, [literal!(entry(b"x-tag", b"changed"))]),
    };
    Send::new(&mut conn)
        .promise(Id::ZERO, 0, &source)
        .expect("promise");
    assert_eq!(source.calls.get(), 1);
    for raw in [4, 8] {
        let id = Id::new(raw).expect("request stream");
        let before = conn.wire_len();
        assert!(matches!(
            Send::new(&mut conn).promise(id, 0, source.next),
            Err(Error::Push(push::Error::Mismatch { push_id: 0 }))
        ));
        assert_eq!(conn.wire_len(), before);
        if raw == 4 {
            Send::new(&mut conn)
                .promise(id, 0, source.first)
                .expect("emitted identity survives mismatch");
        }
    }
}

#[test]
fn goaway_stops_new_pushes() {
    let mut conn = Connection::<_, _, block::Plan>::new().expect("connection");
    conn.allow_push(Role::Server, 2).expect("grant");
    conn.promise(0).expect("initial promise");
    Receive::new(&mut conn)
        .append(
            Id::new(2).expect("peer control"),
            &[7, 1, 2],
            Boundary::More,
        )
        .expect("peer push cutoff");
    assert!(matches!(
        next_event(&mut conn).expect("goaway event"),
        Some(Event::GoAway { id: 2 })
    ));
    for push_id in [1, 2] {
        let before = conn.wire_len();
        assert!(matches!(
            conn.promise(push_id),
            Err(Error::Push(push::Error::GoAway { push_id: actual, cutoff: 2 }))
                if actual == push_id
        ));
        assert_eq!(conn.wire_len(), before);
    }
    conn.promise(0).expect("retained promise below cutoff");
}
