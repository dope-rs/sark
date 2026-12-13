use common::{
    capacity::RESPONSE_OK,
    hpack::{Fields, GET},
    protocol::{Session, session::Frame},
};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        config::Config,
        event::Event,
        machine::Connection,
        machine::ready::{Mismatch, RequestHead, TrailersHead},
    },
    frame,
    stream::{self, Id},
};
use sark_http::field::metadata::{block::Plan, map::record::Entry};
pub mod common;

#[test]
fn heads_move_once() {
    let block = Fields::new(&GET).try_encode().expect("request");
    for (boundary, state) in [
        (Boundary::End, stream::State::HalfClosedRemote),
        (Boundary::More, stream::State::Open),
    ] {
        let mut conn = Session::<Plan>::try_connect().expect("server");
        Session::new(&mut conn)
            .assert_feed(Frame::new(1, &block).try_headers(boundary, frame::Block::End));
        let ready = Session::new(&mut conn)
            .try_next()
            .expect("ingest")
            .expect("head");
        let Event::Head {
            stream_id: key,
            boundary: seen,
            ..
        } = ready.get()
        else {
            panic!("head");
        };
        let key = *key;
        assert!(*seen == boundary && key == Id::FIRST_CLIENT);
        let (head, native) = ready.finish_head::<RequestHead>().expect("request");
        assert!(
            head.into_parts()
                .0
                .iter()
                .any(|field| field.name == b":method")
        );
        assert!(
            native
                .state()
                .streams()
                .get(Id::FIRST_CLIENT)
                .map(|(_, slot)| slot.state())
                == Some(state)
        );
        assert!(!native.has_event() && native.next_event().is_none());
        if boundary == Boundary::End {
            continue;
        }

        Session::new(&mut conn).assert_feed(Frame::new(1, b"x").try_data(Boundary::More));
        assert!(matches!(
            Session::new(&mut conn).try_event(),
            Ok(Some(Event::Data { .. }))
        ));
        let fields = Fields::new(&[Entry::new(b"x-trailer", b"v")])
            .try_never()
            .expect("trailer");
        Session::new(&mut conn)
            .assert_feed(Frame::new(1, &fields).try_headers(Boundary::End, frame::Block::End));
        let trailer = Session::new(&mut conn)
            .try_next()
            .expect("ingest")
            .expect("trailers");
        assert!(
            matches!(trailer.get(), Event::Trailers { stream_id: sid, boundary: Boundary::End, .. } if *sid == key)
        );
        let (head, native) = trailer.finish_head::<TrailersHead>().expect("trailers");
        assert_eq!(head.fields().get(b"x-trailer"), Some(&b"v"[..]));
        assert!(!native.has_event() && native.next_event().is_none());
    }
}

#[test]
fn wrong_variant_mismatch() {
    let mut conn = Connection::<Plan>::with_config(Config {
        stream_capacity: 1,
        ..Config::default()
    })
    .expect("one stream");
    Session::new(&mut conn).try_prime().expect("server fixture");
    let block = Fields::new(&GET).try_encode().expect("request block");
    Session::new(&mut conn)
        .assert_feed(Frame::new(1, &block).try_headers(Boundary::End, frame::Block::End));
    let (key, _) = conn.state().streams().get(Id::FIRST_CLIENT).expect("first");
    conn.egress()
        .respond_key(key, RESPONSE_OK, Boundary::End)
        .expect("close before consumption");
    let ready = conn.next_event().expect("head event");
    let result = ready.finish_head::<TrailersHead>();
    assert!(matches!(result, Err(Mismatch)));
    assert!(!conn.has_event());

    Session::new(&mut conn)
        .assert_feed(Frame::new(3, &block).try_headers(Boundary::End, frame::Block::End));
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("reuse"),
        Some(Event::Head { stream_id: sid, .. }) if sid.id().into_u32() == 3
    ));
}
