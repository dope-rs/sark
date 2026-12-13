use common::{
    capacity,
    hpack::Fields,
    protocol::{
        Session,
        rules::Settings,
        session::{Frame, Wire},
        trailers,
    },
};
use dope_test::alloc::Tracker;
use o3::buffer::pool::Pool;
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::event::Event,
    frame::{Block, numbers::ErrorCode},
    hpack::encode::{Encoder, Mode},
    stream::Id,
};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn rejects_open_trailers() {
    for split in [false, true] {
        let mut conn = Settings::try_trailers().expect("bounded server");
        let mut enc = Encoder::try_new(4096).expect("encoder");
        enc.set_mode(Mode::Plain);
        Session::new(&mut conn).assert_feed(
            capacity::Fields::new(Id::FIRST_CLIENT, &trailers::REQUEST)
                .try_headers(&mut enc, Boundary::More),
        );
        let held = Session::new(&mut conn)
            .try_event()
            .expect("decode")
            .expect("request");
        assert!(matches!(&held, Event::Head { .. }));
        let block = Fields::new(&trailers::FIELDS)
            .try_with(&mut enc)
            .expect("trailer");
        if split {
            let (first, tail) = block.split_at(block.len() / 2);
            assert!(!first.is_empty() && !tail.is_empty());
            Session::new(&mut conn)
                .assert_feed(Frame::new(1, first).try_headers(Boundary::More, Block::More));
            assert!(conn.next_event().is_none());
            Session::new(&mut conn).assert_feed(Frame::new(1, tail).try_continue(Block::End));
        } else {
            let wire = Frame::new(1, &block)
                .try_headers(Boundary::More, Block::End)
                .expect("trailers");
            let pool = Pool::try_new(1, wire.len()).expect("pool");
            let mut lease = pool.acquire().expect("owner");
            lease.try_append(&wire).expect("bytes").commit();
            let retained = lease.freeze().into_shared();
            Tracker::no_alloc(|| {
                let _ = conn.ingress().ingest(retained).expect("decode only");
            });
            assert!(pool.acquire().is_some());
        }
        assert!(matches!(Session::new(&mut conn).try_event(),
            Ok(Some(Event::StreamReset { stream_id: id, error: ErrorCode::ProtocolError, .. }))
                if id == Id::FIRST_CLIENT));
        if split {
            continue;
        }
        Wire::new(conn.protocol().output().0)
            .assert_reset(Id::FIRST_CLIENT, ErrorCode::ProtocolError);
        drop(held);
        conn.consume(usize::MAX);
        let mut next = Fields::new(&trailers::REQUEST)
            .try_with(&mut enc)
            .expect("request");
        let indexed = Fields::new(&trailers::FIELDS)
            .try_with(&mut enc)
            .expect("indexed");
        assert_eq!(indexed.len(), 1);
        next.extend_from_slice(&indexed);
        Session::new(&mut conn)
            .assert_feed(Frame::new(3, &next).try_headers(Boundary::End, Block::End));
        assert!(matches!(Session::new(&mut conn).try_event(),
            Ok(Some(Event::Head { stream_id: id, .. })) if id.id().into_u32() == 3));
    }
}
