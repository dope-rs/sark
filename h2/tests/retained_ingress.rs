use std::{num::NonZero, ops::ControlFlow, pin::Pin, ptr};

use o3::{
    base::cell::region,
    buffer::{pool::Pool, resident, segments, storage::Shared},
    depot,
};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        Error,
        config::{Config, Validated, capacity},
        event::Event,
        machine::Connection,
    },
    frame::Ack,
};
use sark_http::field::metadata::block::{Plan, Response};
use sark_http::field::metadata::section::rules;
pub mod common;

use common::{
    capacity::{POST, Upload},
    protocol::Session,
    retain::{self, Frames, GOAWAY, Ingress, fragments},
};

#[test]
fn slices_owner() {
    let (wire, offset) = try_wire().expect("request fixture");
    let start = offset - 9;
    let pool = Pool::try_new(1, wire.len() - start).expect("receive pool");
    let mut lease = pool.acquire().expect("receive lease");
    lease
        .try_append(&wire[start..])
        .expect("wire fits lease")
        .commit();
    let pooled = lease.freeze();
    let expected = pooled.as_ref().as_ptr() as usize + 9;
    let retained = pooled.into_shared();
    let mut server = Connection::<Plan>::try_new().expect("server allocation");
    let _ = server
        .ingress()
        .ingest(&wire[..start])
        .expect("request head");

    let _ = server
        .ingress()
        .ingest_owned(retained)
        .expect("retained ingress");

    let data = loop {
        let event = Session::new(&mut server)
            .try_event()
            .expect("decode retained input")
            .expect("data event");
        if let Event::Data { data, .. } = event {
            break data;
        }
    };
    assert_eq!(
        data.contiguous().expect("contiguous payload").as_ptr() as usize,
        expected
    );
    assert_eq!(data.contiguous(), Some(b"retained-payload".as_slice()));
}

/// Owner reuse under retained HTTP/2 DATA; TLS staging has its own contract tests.
#[test]
fn reuses_retained_owners() {
    let mut domain = resident::Domain::new();
    region::Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let budget = domain
            .get_mut()
            .try_budget(65 * 512, token.proof())
            .expect("body budget");
        let mut client = Connection::<Response>::try_new().expect("client");
        let stream = client
            .streams()
            .headers()
            .request(POST, Boundary::More)
            .expect("request");
        let plan = Validated::new(Config {
            payload_capacity: capacity::Payload::new(66, 1).expect("retained bodies"),
            ..Config::default()
        })
        .expect("server config");
        let mut server: Connection<Plan, rules::RetainRaw, Shared<resident::State<'_>>> =
            plan.open().expect("server");
        server.ingress().try_bind(budget).expect("bind authority");
        let _ = server
            .ingress()
            .ingest(client.output().0)
            .expect("request head");
        Session::new(&mut server).try_drain().expect("drain input");
        let _ = client
            .ingress()
            .ingest(server.output().0)
            .expect("peer settings");
        Session::new(&mut client).try_drain().expect("drain input");
        client.transfer().drain(usize::MAX);
        server.transfer().drain(usize::MAX);

        let pool = Pool::try_new(65, 16_384).expect("record owners");
        let opaque = *b"retain65";
        let mut bodies = Vec::new();
        for index in 0..65 {
            let record = stream.record((index == 64).then_some(opaque));
            let mut lease = pool.acquire().expect("previous record owner was released");
            lease.try_append(&record).expect("record fits").commit();
            let _ = server
                .ingress()
                .ingest_owned(Shared::<resident::State<'_>>::from(
                    lease.freeze().into_shared(),
                ))
                .expect("record ingress");
            while let Some(mut event) = Session::new(&mut server).try_next().expect("record frames")
            {
                if let Event::Data {
                    data,
                    boundary: Boundary::More,
                    ..
                } = unsafe { event.get_mut() }
                {
                    let data = unsafe { ptr::read(data) };
                    unsafe {
                        event.finish::<false>(None);
                    }
                    assert_eq!(data.contiguous(), Some([b'x'; 512].as_slice()));
                    bodies.push(data);
                } else {
                    event.discard();
                }
            }
        }
        assert_eq!(bodies.len(), 65);
        assert_eq!(budget.resident(), 65 * 512);
        assert_eq!(pool.available(), 65);
        let _ = client
            .ingress()
            .ingest(server.output().0)
            .expect("PING reply");
        let mut acked = false;
        while let Some(event) = Session::new(&mut client).try_event().expect("PING reply") {
            acked |= matches!(event,
                Event::Ping { ack: Ack::Complete, opaque: actual } if actual == opaque);
        }
        assert!(acked);

        let mut end = [0, 0, 0, 0, 1, 0, 0, 0, 0];
        end[5..].copy_from_slice(&stream.into_u32().to_be_bytes());
        let mut lease = pool.acquire().expect("END_STREAM owner");
        lease.try_append(&end).expect("frame fits").commit();
        let _ = server
            .ingress()
            .ingest_owned(Shared::<resident::State<'_>>::from(
                lease.freeze().into_shared(),
            ))
            .expect("END_STREAM ingress");
        let ready = Session::new(&mut server)
            .try_next()
            .expect("decode input")
            .expect("pending result");
        assert!(
            matches!(*ready.get(), Event::Data { ref data, boundary: Boundary::End, .. } if data.is_empty())
        );
        ready.discard();
        assert_eq!(pool.available(), 65);
        drop(bodies);
        assert_eq!(budget.resident(), 0);
    });
}

#[test]
fn compacts_goaway_owner() {
    let (_, mut server, _) = Upload::with_payload(capacity::Payload::default())
        .try_connect()
        .expect("server");
    let pool = Pool::try_new(1, 4096).expect("control owner");
    let mut lease = pool.acquire().expect("receive lease");
    lease
        .try_append(&GOAWAY)
        .expect("control frames fit")
        .commit();
    let shared = lease.freeze().into_shared();
    let original = shared.as_ref().as_ptr() as usize + 17;
    let _ = server
        .ingress()
        .ingest_owned(shared)
        .expect("GOAWAY ingress");
    let Some(Event::GoAway { debug, .. }) = Session::new(&mut server)
        .try_event()
        .expect("decode GOAWAY")
    else {
        panic!("GOAWAY event");
    };
    Session::new(&mut server)
        .try_drain()
        .expect("discard record extension");
    let bytes = debug.contiguous().expect("contiguous debug");
    assert_eq!(bytes, b"bye!");
    assert_ne!(bytes.as_ptr() as usize, original);
    assert_eq!(pool.available(), 1);
}

#[test]
fn preserves_owners() {
    let (wire, offset) = try_wire().expect("request fixture");
    let split = offset + 4;
    let first = Shared::try_copy(&wire[..split]).expect("first retained owner");
    let second = Shared::try_copy(&wire[split..]).expect("second retained owner");
    let mut server = Connection::<Plan>::try_new().expect("server allocation");

    let _ = server
        .ingress()
        .ingest_owned(first)
        .expect("first retained ingress");
    let _ = server
        .ingress()
        .ingest_owned(second)
        .expect("second retained ingress");

    let data = loop {
        let event = Session::new(&mut server)
            .try_event()
            .expect("decode retained input")
            .expect("fragmented data event");
        if let Event::Data { data, .. } = event {
            break data;
        }
    };
    assert_eq!(data.contiguous(), None);
    assert!((data.count()) == (segments::Count::TWO));
    let mut joined = Vec::new();
    for segment in data.chunks() {
        joined.extend_from_slice(segment);
    }
    assert_eq!(joined, b"retained-payload");
}

#[test]
fn retains_live_events() {
    let plan = capacity::Payload::new(3, 1).expect("payload capacity");
    assert_eq!(plan.segments(), 7);
    let (_, mut server, stream) = Upload::with_payload(plan)
        .try_connect()
        .expect("server fixture");
    let wire = stream.data(3);
    let (frames, tail) = wire.as_chunks::<14>();
    assert!(tail.is_empty(), "complete DATA frames");
    let mut held = Vec::new();
    for (index, frame) in frames.iter().enumerate() {
        if index == 0 {
            server.try_chunks(frame).expect("fragmented input");
        } else {
            server.try_owned(frame).expect("retained input");
        }
        let data = loop {
            let mut event = Session::new(&mut server)
                .try_next()
                .expect("decode retained input")
                .expect("retained DATA");
            if let Event::Data {
                stream_id: sid,
                data,
                boundary,
            } = unsafe { event.get_mut() }
            {
                let key = matches!(boundary, Boundary::End).then_some(*sid);
                let data = unsafe { ptr::read(data) };
                unsafe {
                    event.finish::<false>(key);
                }
                break data;
            }
            event.discard();
        };
        held.push(data);
    }
    assert_eq!(held.len(), 3);
    for (data, count) in held.into_iter().zip([
        segments::Count::new(5),
        segments::Count::ONE,
        segments::Count::ONE,
    ]) {
        assert_eq!(data.count(), count);
        assert!(data.chunks().flatten().eq(b"abcde".iter()));
    }
}

#[test]
fn resumes_frame() {
    let plan = capacity::Payload::new(3, 1).expect("payload capacity");
    let (_, mut server, stream) = Upload::with_payload(plan)
        .try_connect()
        .expect("server fixture");
    let wire = stream.data(2);
    let (frames, tail) = wire.as_chunks::<14>();
    assert!(tail.is_empty(), "complete DATA frames");
    let mut frames = frames.iter();
    server
        .try_chunks(frames.next().expect("first frame"))
        .expect("fragmented input");
    let data = loop {
        let mut event = Session::new(&mut server)
            .try_next()
            .expect("decode retained input")
            .expect("first DATA");
        if let Event::Data {
            stream_id: sid,
            data,
            boundary,
        } = unsafe { event.get_mut() }
        {
            let key = matches!(boundary, Boundary::End).then_some(*sid);
            let data = unsafe { ptr::read(data) };
            unsafe {
                event.finish::<false>(key);
            }
            break data;
        }
        event.discard();
    };
    let first = data;
    let second = fragments(frames.next().expect("second frame"));
    for chunk in &second[..4] {
        server.try_owned(chunk).expect("retained input");
    }
    let retained = Shared::try_copy(second[4]).expect("final fragment");
    let error = server.ingress().ingest_owned(retained);
    assert!(
        error.err()
            == Some(Error::Segments(segments::Error::SegmentCapacity(
                depot::capacity::Shortage {
                    requested: NonZero::new(second.len()).expect("frame has physical owners"),
                    available: 2
                }
            )))
    );

    assert_eq!(first.count(), segments::Count::new(5));
    assert!(first.chunks().flatten().eq(b"abcde".iter()));
    drop(first);

    let _ = server.ingress().resume().expect("resume ingress");
    let data = loop {
        let mut event = Session::new(&mut server)
            .try_next()
            .expect("decode retained input")
            .expect("resumed DATA");
        if let Event::Data {
            stream_id: sid,
            data,
            boundary,
        } = unsafe { event.get_mut() }
        {
            let key = matches!(boundary, Boundary::End).then_some(*sid);
            let data = unsafe { ptr::read(data) };
            unsafe {
                event.finish::<false>(key);
            }
            break data;
        }
        event.discard();
    };
    assert!((data.count()) == (segments::Count::new(5)));
    assert!(data.chunks().flatten().eq(b"abcde".iter()));
}

#[test]
fn retains_fragments() {
    let plan = capacity::Payload::new(3, 1)
        .expect("payload capacity")
        .with_arena(15)
        .expect("segment capacity");
    let (_, mut server, stream) = Upload::with_payload(plan)
        .try_connect()
        .expect("server fixture");
    let wire = stream.data(3);
    assert_eq!(wire.len(), 3 * 14);
    let mut held = Vec::new();
    for frame in wire.as_chunks::<14>().0 {
        server.try_chunks(frame).expect("fragmented input");
        let data = loop {
            let mut event = Session::new(&mut server)
                .try_next()
                .expect("decode retained input")
                .expect("retained fragment DATA");
            if let Event::Data {
                stream_id: sid,
                data,
                boundary,
            } = unsafe { event.get_mut() }
            {
                let key = matches!(boundary, Boundary::End).then_some(*sid);
                let data = unsafe { ptr::read(data) };
                unsafe {
                    event.finish::<false>(key);
                }
                break data;
            }
            event.discard();
        };
        held.push(data);
    }
    assert_eq!(held.len(), 3);
    for data in held {
        assert_eq!(data.count(), segments::Count::new(5));
        assert!(data.chunks().flatten().eq(b"abcde".iter()));
    }
}

fn try_wire() -> Result<(Vec<u8>, usize), retain::Error> {
    use common::retain::Error;
    let mut client = Connection::<Response>::try_new().map_err(Error::Config)?;
    let stream = client
        .streams()
        .headers()
        .request(POST, Boundary::More)
        .map_err(Error::Connection)?;
    let sent = client
        .streams()
        .try_send(stream, b"retained-payload", Boundary::End)
        .map_err(Error::Connection)?;
    if !matches!(sent, ControlFlow::Continue(written) if written == b"retained-payload".len()) {
        return Err(Error::Data(sent));
    }
    let wire = client.output().0.to_vec();
    let offset = wire
        .windows(b"retained-payload".len())
        .position(|bytes| bytes == b"retained-payload")
        .ok_or(Error::Payload)?;
    Ok((wire, offset))
}
