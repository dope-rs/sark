use sark_core::manifold::stream::Boundary;
pub mod common;

use common::{
    capacity::{POST, Upload},
    headers::Frames,
    protocol::Session,
};
use dope_test::alloc::Tracker;
use sark_h2::conn::{config::Config, event::Event};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn borrows_without_alloc() {
    let (mut client, mut server, _) = Upload::new(Config::default())
        .try_connect()
        .expect("connected pair");
    let id = client
        .streams()
        .headers()
        .request(POST, Boundary::More)
        .expect("request");
    let wire = client.output().0;
    let mut rest = wire;
    let input: &mut &[u8] = &mut rest;
    let (allocs, _) = Tracker::during(|| {
        let _ = server.ingress().borrow(input).expect("borrowed headers");
    });
    assert_eq!(allocs, 0);
    assert!(input.is_empty());
    assert!(matches!(
        Session::new(&mut server).try_event().expect("decode input"),
        Some(Event::Head { stream_id, .. }) if stream_id.id() == id
    ));
}

#[test]
fn preserves_pressure_input() {
    let (mut client, mut server, _) = Upload::new(Config::default())
        .try_connect()
        .expect("connected pair");
    for _ in 0..3 {
        client
            .streams()
            .headers()
            .request(POST, Boundary::More)
            .expect("request");
    }
    let wire = client.output().0;
    let mut rest = wire;
    for index in 0..3 {
        assert!(
            server
                .ingress()
                .borrow(&mut rest)
                .expect("next header")
                .is_ready()
        );
        assert!(rest.len() < wire.len());
        let before = rest.len();
        assert!(
            server
                .ingress()
                .borrow(&mut rest)
                .expect("pending head")
                .is_ready()
        );
        assert_eq!(rest.len(), before);
        let ready = server.next_event().expect("one head");
        assert!(matches!(ready.get(), Event::Head { .. }));
        ready.discard();
        assert_eq!(rest.is_empty(), index == 2);
    }
    assert!(server.next_event().is_none());
}

#[test]
fn retains_continuations() {
    let (_, mut server, _) = Upload::new(Config::default())
        .try_connect()
        .expect("connected pair");
    let (first, second) = Frames::try_new(3)
        .expect("stream")
        .try_split()
        .expect("fragments");
    for owner in [first, second] {
        let mut rest = owner.as_ref();
        let _ = server.ingress().borrow(&mut rest).expect("defer fragment");
        assert_eq!(rest, owner.as_ref());
        let _ = server
            .ingress()
            .ingest_owned(owner)
            .expect("retained fragment");
    }
    assert!(matches!(
        Session::new(&mut server).try_event().expect("decode input"),
        Some(Event::Head { .. })
    ));
}
