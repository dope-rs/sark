use common::{
    capacity::{POST, Upload},
    protocol::{Session, session::Frame},
};
use std::ops::ControlFlow;

use dope_test::alloc::Tracker;
use o3::buffer::{segments, storage::Shared};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    ClientRole, ServerRole,
    conn::{
        config::Config,
        event::Event,
        machine::{Connection, streams},
    },
};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn padded_is_zero_alloc() {
    let (_, mut server, id) = Upload::new(Config::default())
        .try_connect()
        .expect("upload fixture");
    let wire = Frame::new(id.into_u32(), b"abcdefghijkl")
        .try_padded(Boundary::More, 2)
        .expect("padded DATA fixture");
    let wire = Shared::try_copy(&wire).expect("padded DATA owner");
    let mut received = false;

    let (allocs, _) = Tracker::during(|| {
        let _ = server
            .ingress()
            .ingest_owned(wire)
            .expect("ingest padded DATA");
        received = matches!(
            Session::new(&mut server).try_event().expect("decode data"),
            Some(Event::Data { data, .. }) if data.chunks().flatten().eq(b"abcdefghijkl".iter())
        );
    });

    assert_eq!(allocs, 0);
    assert!(received);
}

#[test]
fn segments_are_zero_alloc() {
    let (_, mut server, id) = Upload::new(Config::default())
        .try_connect()
        .expect("upload fixture");
    let wire = Frame::new(id.into_u32(), b"abcdefghijkl")
        .try_data(Boundary::More)
        .expect("DATA fixture");
    let chunks = [
        (Shared::try_copy(&wire[..18]).expect("first DATA segment")),
        (Shared::try_copy(&wire[18..19]).expect("second DATA segment")),
        (Shared::try_copy(&wire[19..20]).expect("third DATA segment")),
        (Shared::try_copy(&wire[20..]).expect("fourth DATA segment")),
    ];
    let mut received = false;

    let (allocs, _) = Tracker::during(|| {
        for chunk in chunks {
            let _ = server
                .ingress()
                .ingest_owned(chunk)
                .expect("ingest DATA segment");
        }
        received = matches!(
            Session::new(&mut server).try_event().expect("decode data"),
            Some(Event::Data { data, .. })
                if data.count() == segments::Count::new(4) && data.chunks().flatten().eq(b"abcdefghijkl".iter())
        );
    });

    assert_eq!(allocs, 0);
    assert!(received);
}

#[test]
fn key_send_is_zero_alloc() {
    let mut client = Connection::<ClientRole>::try_new().expect("client connection");
    let key = client
        .streams()
        .headers()
        .request_key(&POST[..3], Boundary::More)
        .expect("open keyed upload");
    let (sent, allocs) = Tracker::count(|| {
        client
            .streams()
            .try_to(key, b"ab", b"cd", Boundary::End, streams::Limit::MAX)
            .expect("send keyed DATA")
    });
    assert_eq!(allocs, 0);
    assert!(matches!(sent, ControlFlow::Continue(4)));

    let mut server = Connection::<ServerRole>::try_new().expect("server connection");
    let _ = server
        .ingress()
        .ingest(client.output().0)
        .expect("ingest keyed upload");
    let mut received = false;
    while let Some(event) = Session::new(&mut server)
        .try_event()
        .expect("decode upload")
    {
        if let Event::Data {
            stream_id: sid,
            data,
            boundary,
        } = &event
        {
            assert_eq!(sid.id(), key.id());
            assert_eq!(*boundary, Boundary::End);
            assert!(data.chunks().flatten().eq(b"abcd"));
            received = true;
        }
    }
    assert!(received);
}
