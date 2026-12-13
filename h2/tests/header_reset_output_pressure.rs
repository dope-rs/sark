pub mod common;

use std::{num::NonZero, ops::ControlFlow};

use common::{
    capacity::{Fragments, RESPONSE_OK, RETAINED_BODY, Upload},
    headers,
    hpack::{Fields, GET},
    protocol::{Session, session::Wire},
};
use o3::buffer::storage::Shared;
use sark_core::manifold::{client::io, stream::Boundary};
use sark_h2::{
    conn::{
        config::Config,
        event::Event,
        machine::{Connection, streams::Writer},
    },
    frame::numbers::ErrorCode,
};
use sark_http::field::metadata::block::Response;

#[test]
fn drains_pending_resets() {
    let mut client = Connection::<Response>::with_config(Config {
        outbound_capacity: 85,
        ..Config::default()
    })
    .expect("client");
    client.consume(usize::MAX);
    let keys = [(); 3].map(|()| {
        let key = client
            .egress()
            .request_key(headers::GET, Boundary::End)
            .expect("stream");
        client.consume(usize::MAX);
        key
    });
    for n in 0..5 {
        client.ping([n; 8]).expect("fill output");
    }
    let (a, b) = client.protocol().output();
    let pings = [a, b].concat();
    for key in keys {
        client
            .egress()
            .try_cancel(key, ErrorCode::Cancel)
            .expect("cancel");
    }
    assert_eq!(client.state().streams().active_len(), 0);
    let mut bytes = [0; 124];
    assert_eq!(client.protocol().queued(), bytes.len());
    for (start, end, left) in [(0, 12, 86), (12, 13, 98), (13, 111, 13), (111, 124, 0)] {
        let output = client.take_write(&mut bytes[start..end]).expect("drain");
        assert!(matches!(output, io::Output::Buffered(n) if n == end - start));
        let (a, b) = client.protocol().output();
        assert_eq!(a.len() + b.len(), left);
        assert_eq!(client.protocol().queued(), bytes.len() - end);
    }
    assert_eq!(bytes[..85], pings);
    let (frames, tail) = bytes[85..].as_chunks::<13>();
    assert_eq!((frames.len(), tail.len()), (keys.len(), 0));
    for (frame, key) in frames.iter().zip([keys[0], keys[2], keys[1]]) {
        Wire::new(frame).assert_reset(key.id(), ErrorCode::Cancel);
    }
}

#[test]
fn retires_before_pressure() {
    for split in [false, true] {
        let (_, mut server, id) = Upload::new(Config {
            outbound_capacity: 63,
            ..Config::default()
        })
        .try_connect()
        .expect("upload");
        for _ in 0..3 {
            server.ping([0; 8]).expect("fill output");
        }
        let block = Fields::new(&GET).try_encode().expect("malformed trailers");
        let chunk = if split { 1 } else { block.len() };
        let frames = Fragments::new(id, Boundary::End, &block)
            .try_split(NonZero::new(chunk).expect("fragment"))
            .expect("header frames");
        for frame in &frames[..frames.len() - 1] {
            let _ = server.ingress().ingest(frame).expect("continuation prefix");
        }
        let last = frames.last().expect("last header frame");
        let result = if split {
            server.ingress().ingest(last)
        } else {
            let mut bytes = last.as_slice();
            let result = server.ingress().borrow(&mut bytes);
            assert!(bytes.is_empty());
            result
        };
        assert!(result.is_err_and(|error| error.is_pressure()));
        assert!(server.is_blocked());
        assert!(!server.state().streams().get(id).is_some());
        assert!(matches!(
            Session::new(&mut server).try_event().expect("decode input"),
            Some(Event::StreamReset {
        stream_id: stream, error: ErrorCode::ProtocolError, ..
        }) if stream.id() == id
        ));
        server.consume(usize::MAX);
        let _ = server.ingress().resume().expect("resume after reset");
        assert!(server.next_event().is_none());
    }
}

#[test]
fn retires_output_once() {
    for split in [false, true] {
        let (_, mut server, id) = Upload::new(Config::default())
            .try_connect()
            .expect("upload");
        server
            .egress()
            .respond(id, RESPONSE_OK, Boundary::More)
            .expect("response");
        server.consume(usize::MAX);
        let credit = server.state().flow().send_window();
        let body = Shared::try_copy(&RETAINED_BODY).expect("body owner");
        let key = server
            .state()
            .streams()
            .get(id)
            .map(|(key, _)| key)
            .expect("active stream");
        let sent = {
            let mut retained = body.try_clone().expect("retained body");
            Writer::try_parts(server.egress(), key, &[], &mut retained, 0, Boundary::More)
                .expect("retained body")
        };
        assert!(matches!(sent, ControlFlow::Continue(count) if count == RETAINED_BODY.len()));
        let block = Fields::new(&GET).try_encode().expect("malformed trailers");
        let chunk = if split { 1 } else { block.len() };
        let frames = Fragments::new(id, Boundary::End, &block)
            .try_split(NonZero::new(chunk).expect("fragment"))
            .expect("header frames");
        for frame in frames {
            let _ = server.ingress().ingest(&frame).expect("reject trailers");
        }
        assert!(
            Session::new(&mut server)
                .try_next()
                .expect("pending reset")
                .is_some()
        );
        assert_eq!(server.state().streams().active_len(), 0);
        assert!(server.has_event());
        let event = Session::new(&mut server)
            .try_event()
            .expect("decode reset")
            .expect("reset event");
        let retired = match event {
            Event::StreamReset { retired, .. } => retired,
            _ => None,
        }
        .expect("retained output retirement");
        assert_eq!(retired.charge.logical, RETAINED_BODY.len());
        assert!(server.state().flow().send_window() == credit);
        assert!(server.next_event().is_none());
    }
}
