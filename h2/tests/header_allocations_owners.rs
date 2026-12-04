use std::{cell::Cell, iter};

use common::{headers::Frames, protocol::Session};
use o3::buffer::pool::Pool;
use sark_h2::conn::event::Event;

pub mod common;

use dope_test::alloc::Tracker;
use o3::buffer::storage::Shared;
use sark_h2::{
    ServerRole,
    conn::{
        config::{Config, Validated},
        machine::Connection,
    },
    frame::{Ack, payload::Ping},
};
use sark_http::{field::metadata::section::rules, preface::CLIENT_PREFACE};

use crate::common::INITIAL_SETTINGS;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn run_has_no_alloc() {
    let config = (Validated::new(Config::default())).expect("default H2 configuration");
    let mut conn: Connection<ServerRole, rules::Discard> =
        (config.open()).expect("server allocation");
    Session::new(&mut conn)
        .try_prime()
        .expect("client preface and settings");

    let mut warm = Frames::try_new(1)
        .expect("fixture stream")
        .try_owners()
        .expect("header fixture construction")
        .into_iter();
    assert!(warm.len() > 16 && warm.len() <= 65);
    let _ = (conn.ingress().ingest_from(&mut warm))
        .as_ref()
        .expect("warm owner run");
    assert!(warm.next().is_none());
    Session::new(&mut conn)
        .try_finish()
        .ok()
        .expect("request must accept a terminal response");

    let mut frames = Frames::try_new(3)
        .expect("fixture stream")
        .try_owners()
        .expect("header fixture construction")
        .into_iter();
    assert!(frames.len() > 16 && frames.len() <= 65);
    let (count, _) = Tracker::during(|| {
        let _ = (conn.ingress().ingest_from(&mut frames))
            .as_ref()
            .expect("measured owner run");
        Session::new(&mut conn)
            .try_finish()
            .ok()
            .expect("request must accept a terminal response");
    });
    assert!(frames.next().is_none());
    assert_eq!(count, 0);
}

#[test]
fn run_combines_owners() {
    let config = (Validated::new(Config::default())).expect("default H2 configuration");
    let mut conn: Connection<ServerRole, rules::Discard> =
        (config.open()).expect("server allocation");
    Session::new(&mut conn)
        .try_prime()
        .expect("client preface and settings");

    let wire = Frames::try_new(1)
        .expect("fixture stream")
        .try_wire()
        .expect("header fixture construction");
    assert!(wire.len() > 16 && wire.len() <= 65);
    let wire = wire.into_iter().flatten().collect::<Vec<_>>();
    let chunks = (wire
        .chunks(13)
        .map(Shared::try_copy)
        .collect::<Result<Vec<_>, _>>())
    .expect("chunk allocation");
    let mut source = chunks.into_iter();
    let _ = (conn.ingress().ingest_from(&mut source))
        .as_ref()
        .expect("combined owner run");
    assert!(source.next().is_none());
    Session::new(&mut conn)
        .try_finish()
        .ok()
        .expect("request must accept a terminal response");
}

#[test]
fn feed_releases_owners() {
    let config = (Validated::new(Config::default())).expect("default H2 configuration");
    let mut conn: Connection<ServerRole, rules::Discard> =
        (config.open()).expect("server allocation");
    Session::new(&mut conn)
        .try_prime()
        .expect("client preface and settings");

    let frames = Frames::try_new(1)
        .expect("fixture stream")
        .try_wire()
        .expect("header fixture construction");
    assert!(frames.len() > 16 && frames.len() <= 65);
    let capacity = (frames.iter().map(Vec::len).max()).expect("owner frames");
    let pool = (Pool::try_new(1, capacity)).expect("receive pool allocation");
    for frame in frames {
        let mut lease = (pool.acquire())
            .expect("the preceding receive owner was released after synchronous HPACK feed");
        lease
            .try_append(&frame)
            .expect("frame fits receive lease")
            .commit();
        let _ = (conn.ingress().ingest_owned(lease.freeze().into_shared()))
            .as_ref()
            .expect("retained owner frame");
    }
    assert!(
        pool.acquire().is_some(),
        "the final receive owner is independent from the published request owner",
    );
    Session::new(&mut conn)
        .try_finish()
        .ok()
        .expect("request must accept a terminal response");
}

#[test]
fn run_releases_before_pull() {
    let config = (Validated::new(Config::default())).expect("default H2 configuration");
    let mut conn: Connection<ServerRole, rules::Discard> =
        (config.open()).expect("server allocation");
    Session::new(&mut conn)
        .try_prime()
        .expect("client preface and settings");

    let frames = Frames::try_new(1)
        .expect("fixture stream")
        .try_wire()
        .expect("header fixture construction");
    assert!(frames.len() > 16 && frames.len() <= 65);
    let capacity = (frames.iter().map(Vec::len).max()).expect("owner frames");
    let pool = (Pool::try_new(1, capacity)).expect("receive pool allocation");
    {
        let mut frames = frames.into_iter();
        let mut source = iter::from_fn(|| {
            let frame = frames.next()?;
            let mut lease =
                (pool.acquire()).expect("ReceiveRun pulled before releasing the preceding owner");
            lease
                .try_append(&frame)
                .expect("frame fits receive lease")
                .commit();
            Some(lease.freeze().into_shared())
        });
        let _ = (conn.ingress().ingest_from(&mut source))
            .as_ref()
            .expect("owner run");
    }
    assert!(
        pool.acquire().is_some(),
        "ReceiveRun retained no transport owner after header commit",
    );
    Session::new(&mut conn)
        .try_finish()
        .ok()
        .expect("request must accept a terminal response");
}

#[test]
fn run_stops_when_blocked() {
    let config = (Validated::new(Config::default())).expect("single-event server config");
    let mut conn: Connection<ServerRole, rules::Discard> =
        (config.open()).expect("server allocation");
    conn.transfer().drain(usize::MAX);
    let _ = (conn.ingress().ingest(CLIENT_PREFACE))
        .as_ref()
        .expect("client preface");
    Session::new(&mut conn).try_drain().expect("drain input");
    let _ = (conn.ingress().ingest(INITIAL_SETTINGS))
        .as_ref()
        .expect("initial settings");
    Session::new(&mut conn).try_drain().expect("drain input");
    conn.transfer().drain(usize::MAX);

    let mut blocker = Vec::new();
    (Ping {
        ack: Ack::Required,
        opaque: [7; 8],
    }
    .encode(&mut blocker))
    .as_ref()
    .expect("test operation must succeed");
    let _ = (conn.ingress().ingest(&blocker))
        .as_ref()
        .expect("blocking ping");

    let mut frames = Frames::try_new(1)
        .expect("fixture stream")
        .try_wire()
        .expect("header fixture construction");
    assert!(frames.len() > 16 && frames.len() <= 65);
    let owners = frames.len();
    let mut tail = Vec::new();
    (Ping {
        ack: Ack::Required,
        opaque: [9; 8],
    }
    .encode(&mut tail))
    .as_ref()
    .expect("test operation must succeed");
    frames.push(tail);
    let capacity = (frames.iter().map(Vec::len).max()).expect("batched frames");
    let pool = (Pool::try_new(1, capacity)).expect("receive pool allocation");
    let pulls = Cell::new(0usize);
    let mut frames = frames.into_iter();
    let mut source = iter::from_fn(|| {
        let frame = frames.next()?;
        pulls.set(pulls.get() + 1);
        let frozen = pool
            .try_copy(&frame)
            .expect("frame fits receive lease")
            .expect("ReceiveRun pulled across a blocked event boundary");
        Some(frozen.into_shared())
    });

    assert!(
        conn.ingress()
            .ingest_from(&mut source)
            .expect("pending source")
            .is_ready()
    );
    assert_eq!(pulls.get(), 0);
    let ready = Session::new(&mut conn)
        .try_next()
        .expect("decode input")
        .expect("pending result");
    assert!(matches!(*ready.get(), Event::Ping {
        ack: Ack::Required,
        opaque
    } if opaque == [7; 8]));
    ready.discard();
    let _ = (conn.ingress().ingest_from(&mut source))
        .as_ref()
        .expect("request source resumes");
    assert_eq!(pulls.get(), owners);
    Session::new(&mut conn)
        .try_finish()
        .ok()
        .expect("request must accept a terminal response");

    let _ = (conn.ingress().ingest_from(&mut source))
        .as_ref()
        .expect("tail run");
    assert_eq!(pulls.get(), owners + 1);
    let ready = Session::new(&mut conn)
        .try_next()
        .expect("decode input")
        .expect("pending result");
    assert!(matches!(*ready.get(), Event::Ping {
        ack: Ack::Required,
        opaque
    } if opaque == [9; 8]));
    ready.discard();
    assert!(source.next().is_none());
}

#[test]
fn blocked_keeps_owner() {
    let config = (Validated::new(Config::default())).expect("single-event server config");
    let mut conn: Connection<ServerRole, rules::Discard> =
        (config.open()).expect("server allocation");
    conn.transfer().drain(usize::MAX);
    let _ = (conn.ingress().ingest(CLIENT_PREFACE))
        .as_ref()
        .expect("client preface");
    Session::new(&mut conn).try_drain().expect("drain input");
    let _ = (conn.ingress().ingest(INITIAL_SETTINGS))
        .as_ref()
        .expect("initial settings");
    Session::new(&mut conn).try_drain().expect("drain input");
    conn.transfer().drain(usize::MAX);

    let mut ping = Vec::new();
    (Ping {
        ack: Ack::Required,
        opaque: [7; 8],
    }
    .encode(&mut ping))
    .as_ref()
    .expect("test operation must succeed");
    let _ = (conn.ingress().ingest(&ping))
        .as_ref()
        .expect("blocking ping");

    let frames = Frames::try_new(1)
        .expect("fixture stream")
        .try_wire()
        .expect("header fixture construction");
    assert!(frames.len() > 16 && frames.len() <= 65);
    let wire = frames.into_iter().flatten().collect::<Vec<_>>();
    let pool = Pool::try_new(1, wire.len()).expect("receive pool allocation");
    let last = pool
        .try_copy(&wire)
        .expect("request fits receive lease")
        .expect("receive lease");
    assert!(
        conn.ingress()
            .ingest_owned(last.into_shared())
            .expect("pending owner")
            .is_ready()
    );
    assert!(
        pool.acquire().is_none(),
        "the final owner must remain replayable while commit is blocked"
    );
    let ready = Session::new(&mut conn)
        .try_next()
        .expect("decode input")
        .expect("pending result");
    assert!(matches!(*ready.get(), Event::Ping {
        ack: Ack::Required,
        opaque
    } if opaque == [7; 8]));
    ready.discard();
    let _ = (conn.ingress().resume())
        .as_ref()
        .expect("blocked event resumes");
    assert!(
        pool.acquire().is_some(),
        "the final receive owner was released immediately after commit",
    );
    Session::new(&mut conn)
        .try_finish()
        .ok()
        .expect("request must accept a terminal response");
}
