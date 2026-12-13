use std::num::NonZero;

use sark_h2::{conn::event::Event, frame::numbers::ErrorCode};
use sark_http::field::metadata::{
    block::{Plan, Response, Validation},
    hpack::decode::Admission,
};
pub mod common;

use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{Error, config::Config, machine::Connection},
    frame::{Ack, Block, HEADER_LEN, layout::Headers, payload::Continuation},
    hpack::encode::Encoder,
};
use sark_http::field::metadata::map::record::Entry;

use crate::common::{capacity, protocol::Session};

#[test]
fn events_are_not_replayed() {
    let mut client = Connection::<Response>::try_new().expect("client");
    Session::new(&mut client)
        .try_prime()
        .expect("peer settings");
    let mut server = Connection::<Plan>::try_new().expect("construct the ping server");
    server.ping([1; 8]).expect("queue the first ping");
    server.ping([2; 8]).expect("queue the second ping");

    assert!(
        client
            .ingress()
            .ingest(server.protocol().output().0)
            .expect("input")
            .is_ready()
    );
    let ready = Session::new(&mut client)
        .try_next()
        .expect("decode input")
        .expect("pending result");
    assert!(matches!(*ready.get(), Event::SettingsApplied));
    drop(ready);
    assert!(
        client
            .ingress()
            .resume()
            .expect("preserve pending event")
            .is_ready()
    );
    let ready = client.next_event().expect("same pending event");
    assert!(matches!(ready.get(), Event::SettingsApplied));
    ready.discard();
    assert!(client.ingress().resume().expect("next ping").is_ready());
    let ready = Session::new(&mut client)
        .try_next()
        .expect("decode input")
        .expect("pending result");
    assert!(matches!(*ready.get(), Event::Ping {
            ack: Ack::Required,
            opaque: actual,
        } if actual == [1; 8]));
    ready.discard();
    let _ = client
        .ingress()
        .resume()
        .expect("resume after releasing the first ping event");
    let ready = Session::new(&mut client)
        .try_next()
        .expect("decode input")
        .expect("pending result");
    assert!(matches!(*ready.get(), Event::Ping {
            ack: Ack::Required,
            opaque: actual,
        } if actual == [2; 8]));
    ready.discard();
    assert!(
        client
            .ingress()
            .resume()
            .expect("input exhausted")
            .is_pending()
    );
    assert!(client.next_event().is_none());
}

#[test]
fn headers_resume_once() {
    let (mut client, mut server, id) = capacity::Upload::new(Config {
        outbound_capacity: 4 * (HEADER_LEN + 8) - 1,
        ..Config::default()
    })
    .try_connect()
    .expect("capacity fixture");
    for value in [1, 2] {
        server.ping([0; 8]).expect("reserve output");
        client.ping([value; 8]).expect("queue ping");
    }
    let mut wire = client.protocol().output().0.to_vec();
    client.consume(usize::MAX);

    let mut encoder = Encoder::try_new(4096).expect("HPACK encoder capacity");
    let mut block = Vec::new();
    encoder
        .try_encode([Entry::new(b"x-trailer", &[b'x'; 128])], &mut block)
        .expect("HPACK table");
    let (first, tail) = block.split_last_chunk::<64>().expect("continuation bytes");
    Headers::new(id, Boundary::End, Block::More, None, first)
        .expect("construct the pressured HEADERS fragment")
        .encode(&mut wire)
        .expect("frame allocation");
    for (index, part) in tail.chunks(1).enumerate() {
        let chain = if index + 1 == tail.len() {
            Block::End
        } else {
            Block::More
        };
        Continuation::new(id, chain, part)
            .expect("continuation")
            .encode(&mut wire)
            .expect("frame allocation");
    }

    assert!(
        server
            .ingress()
            .ingest(&wire)
            .expect("pending ping")
            .is_ready()
    );
    for value in [1, 2] {
        if value == 2 {
            assert!(matches!(
                server.ingress().resume(),
                Err(Error::OutputAppend(_))
            ));
            assert!(server.is_blocked());
            assert!(!server.has_event());
            server.consume(1);
            assert!(server.ingress().resume().expect("retry ping").is_ready());
            assert!(!server.is_blocked());
        }
        assert!(matches!(
            Session::new(&mut server).try_event().expect("decode ping"),
            Some(Event::Ping { ack: Ack::Required, opaque }) if opaque == [value; 8]
        ));
    }
    assert!(server.ingress().resume().expect("trailers").is_ready());
    assert!(matches!(
        Session::new(&mut server).try_event().expect("decode trailers"),
        Some(Event::Trailers {
            stream_id: actual,
            boundary: Boundary::End,
            head,
        }) if actual == id && head.fields().iter().any(|field| {
            field.name == b"x-trailer" && field.value == [b'x'; 128]
        })
    ));
    assert!(server.ingress().resume().expect("exhausted").is_pending());
}

#[test]
fn cancelled_headers_resume() {
    let (mut client, mut server, id) = capacity::Upload::new(Config::default())
        .try_connect()
        .expect("capacity fixture");
    for value in [1, 2] {
        client.ping([value; 8]).expect("fill events");
    }
    let mut wire = client.protocol().output().0.to_vec();
    Headers::new(id, Boundary::End, Block::More, None, &[])
        .expect("pending trailers")
        .encode(&mut wire)
        .expect("header frame");
    let _ = server.ingress().ingest(&wire).expect("header prefix");
    let key = server
        .state()
        .streams()
        .get(id)
        .map(|(key, _)| key)
        .expect("active stream");
    server.egress().cancel(key, ErrorCode::Cancel);

    let mut encoder = Encoder::try_new(4096).expect("HPACK encoder");
    let mut block = Vec::new();
    encoder
        .try_encode([Entry::new(b"x-trailer", b"cancelled")], &mut block)
        .expect("HPACK block");
    wire.clear();
    Continuation::new(id, Block::More, &block)
        .expect("nonfinal continuation")
        .encode(&mut wire)
        .expect("continuation frame");
    Continuation::new(id, Block::End, &[])
        .expect("final continuation")
        .encode(&mut wire)
        .expect("continuation frame");
    assert!(
        server
            .ingress()
            .ingest(&wire)
            .expect("buffer continuation")
            .is_ready()
    );
    for retry in 0..64 {
        assert!(
            server.ingress().resume().expect("pending ping").is_ready(),
            "retry {retry} must not consume the continuation budget"
        );
    }
    for value in [1, 2] {
        let ready = Session::new(&mut server)
            .try_next()
            .expect("decode input")
            .expect("pending result");
        assert!(matches!(*ready.get(), Event::Ping {
        ack: Ack::Required,
        opaque,
        } if opaque == [value; 8]));
        ready.discard();
    }
    Session::new(&mut server)
        .try_drain()
        .expect("finish cancelled headers");
    assert!(server.next_event().is_none());
    assert!(!server.state().streams().get(id).is_some());
}

#[test]
fn reset_resumes_once() {
    let (mut client, mut server, id) = capacity::Upload::new(Config::default())
        .try_connect()
        .expect("capacity fixture");
    client.ping([1; 8]).expect("queue the first ping");
    client.ping([2; 8]).expect("queue the second ping");
    let mut wire = client.protocol().output().0.to_vec();
    client.consume(usize::MAX);

    let mut encoder = Encoder::try_new(4096).expect("HPACK encoder capacity");
    let mut block = Vec::new();
    encoder
        .try_encode([Entry::new(b"x-trailer", b"rejected")], &mut block)
        .expect("HPACK table");
    for frame in capacity::Fragments::new(id, Boundary::More, &block)
        .try_split(NonZero::new(block.len() / 2).expect("fragment size"))
        .expect("header fragments")
    {
        wire.extend_from_slice(&frame);
    }

    assert!(
        server
            .ingress()
            .ingest(&wire)
            .expect("pending ping")
            .is_ready()
    );
    assert!(matches!(
        Session::new(&mut server).try_event().expect("decode input"),
        Some(Event::Ping { opaque, .. }) if opaque == [1; 8]
    ));
    assert!(matches!(
        Session::new(&mut server).try_event().expect("decode input"),
        Some(Event::Ping { opaque, .. }) if opaque == [2; 8]
    ));
    let _ = server
        .ingress()
        .resume()
        .expect("resume the rejected fragmented header block");
    let event = Session::new(&mut server)
        .try_event()
        .expect("decode rejected trailers")
        .expect("rejected trailer event");
    let Event::StreamReset {
        stream_id: actual,
        error,
        retired,
        validation: check,
    } = event
    else {
        assert!(matches!(event, Event::StreamReset { .. }), "expected reset");
        return;
    };
    assert_eq!(actual, id);
    assert_eq!(error, ErrorCode::ProtocolError);
    assert!(retired.is_none());
    assert!(
        check.is_none(),
        "boundary rejection precedes header validation"
    );
    assert!(server.next_event().is_none());
    assert!(!server.state().streams().get(id).is_some());
}

#[test]
fn malformed_cause() {
    let (_, mut server, id) = capacity::Upload::new(Config::default())
        .try_connect()
        .expect("connected upload");
    let mut encoder = Encoder::try_new(4096).expect("HPACK encoder");
    let mut block = Vec::new();
    encoder
        .try_encode([Entry::new(b":method", b"GET")], &mut block)
        .expect("HPACK table");
    let mut wire = Vec::new();
    Headers::new(id, Boundary::End, Block::End, None, &block)
        .expect("malformed trailer")
        .encode(&mut wire)
        .expect("encoded trailer");
    let _ = server.ingress().ingest(&wire).expect("trailer rejection");
    let event = Session::new(&mut server)
        .try_event()
        .expect("decode rejection")
        .expect("rejection event");
    let Event::StreamReset {
        stream_id: actual,
        error,
        retired,
        validation: check,
    } = event
    else {
        assert!(matches!(event, Event::StreamReset { .. }), "expected reset");
        return;
    };
    assert_eq!(actual, id);
    assert_eq!(error, ErrorCode::ProtocolError);
    assert!(retired.is_none());
    let check = check.expect("exact rejected header validation");
    assert!(matches!(check.admit, Admission::Admitted), "{check:?}");
    assert!(matches!(check.sealed, Validation::Valid), "{check:?}");
    assert!(matches!(check.finished, Validation::Malformed), "{check:?}");
    assert!(server.next_event().is_none());
    assert!(!server.state().streams().get(id).is_some());
}
