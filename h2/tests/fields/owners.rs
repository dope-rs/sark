use crate::common::{
    headers::Frames,
    protocol::{Session, conn::Controls},
};
use o3::buffer::{pool::Pool, storage::Shared};
use sark_core::http::field::metadata::{block::Plan, section::rules::Discard};
use sark_h2::{
    conn::{
        config::{Config, Validated},
        event::Event,
        machine::Connection,
    },
    frame::Ack,
};

#[test]
fn owner_boundaries() {
    let frames = Frames::try_new(1)
        .expect("stream")
        .try_wire()
        .expect("headers");
    assert!((17..=65).contains(&frames.len()));
    let plan = Validated::new(Config::default()).expect("server configuration");
    for combined in [false, true] {
        let mut conn: Connection<Plan, Discard> = plan.open().expect("server");
        Session::new(&mut conn).try_prime().expect("preface");
        if combined {
            let chunks = frames
                .concat()
                .chunks(13)
                .map(Shared::try_copy)
                .collect::<Result<Vec<_>, _>>()
                .expect("combined owners");
            let mut source = chunks.into_iter();
            let _ = conn
                .ingress()
                .ingest_from(&mut source)
                .expect("combined run");
            assert!(source.next().is_none());
        } else {
            let size = frames.iter().map(Vec::len).max().expect("owner frames");
            let pool = Pool::try_new(1, size).expect("single lease");
            for frame in &frames {
                let mut lease = pool.acquire().expect("previous lease released");
                lease.try_append(frame).expect("frame fits").commit();
                let _ = conn
                    .ingress()
                    .ingest(lease.freeze().into_shared())
                    .expect("feed");
            }
            assert!(
                pool.acquire().is_some(),
                "last owner released before response"
            );
        }
        Session::new(&mut conn)
            .try_finish()
            .expect("terminal response");
    }
}

#[test]
fn blocked_owners() {
    let plan = Validated::new(Config::default()).expect("server configuration");
    let mut frames = Frames::try_new(1)
        .expect("stream")
        .try_wire()
        .expect("headers");
    assert!((17..=65).contains(&frames.len()));
    let single = vec![frames.concat()];
    frames.push(Controls::new(Ack::Required).try_ping([9; 8]).expect("tail"));
    let blocker = Controls::new(Ack::Required)
        .try_ping([7; 8])
        .expect("blocking ping");
    for (batch, input) in [(true, frames), (false, single)] {
        let mut conn: Connection<Plan, Discard> = plan.open().expect("server");
        Session::new(&mut conn).try_prime().expect("preface");
        let _ = conn.ingress().ingest(&blocker).expect("ping");
        let size = input.iter().map(Vec::len).max().expect("owners");
        let pool = Pool::try_new(1, size).expect("single lease");
        let mut source = input.iter().map(|bytes| {
            pool.try_copy_mut(bytes)
                .expect("frame fits")
                .expect("previous lease released")
                .freeze()
                .into_shared()
        });
        if batch {
            assert!(
                conn.ingress()
                    .ingest_from(&mut source)
                    .expect("blocked batch")
                    .is_ready()
            );
            assert_eq!(source.len(), input.len());
        } else {
            let last = source.next().expect("complete request");
            assert!(
                conn.ingress()
                    .ingest(last)
                    .expect("blocked owner")
                    .is_ready()
            );
            assert!(pool.acquire().is_none(), "owner must remain replayable");
        }
        let ready = Session::new(&mut conn)
            .try_next()
            .expect("decode")
            .expect("blocking event");
        assert!(matches!(*ready.get(), Event::Ping {
            ack: Ack::Required, opaque
        } if opaque == [7; 8]));
        ready.discard();

        if batch {
            let _ = conn
                .ingress()
                .ingest_from(&mut source)
                .expect("resume batch");
            assert_eq!(source.len(), 1);
        } else {
            let _ = conn.ingress().resume().expect("resume owner");
        }
        assert!(pool.acquire().is_some(), "last lease released on commit");
        Session::new(&mut conn)
            .try_finish()
            .expect("terminal response");
        if batch {
            let _ = conn.ingress().ingest_from(&mut source).expect("tail run");
            assert_eq!(source.len(), 0);
            let tail = Session::new(&mut conn)
                .try_next()
                .expect("decode")
                .expect("tail event");
            assert!(matches!(*tail.get(), Event::Ping {
                ack: Ack::Required, opaque
            } if opaque == [9; 8]));
            tail.discard();
        }
        assert!(source.next().is_none());
    }
}
