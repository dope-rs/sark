pub mod common;

use std::{num::NonZero, ops::ControlFlow};

use common::{
    capacity::{Fragments, RESPONSE_OK, RETAINED_BODY, Upload},
    hpack::{Fields, GET},
    protocol::Session,
};
use o3::buffer::storage::Shared;
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{config::Config, event::Event, machine::streams::Writer},
    frame::numbers::ErrorCode,
};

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
            server.control().ping([0; 8]).expect("fill output");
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
        assert!(!server.status().streams().get(id).is_some());
        assert!(matches!(
            Session::new(&mut server).try_event().expect("decode input"),
            Some(Event::StreamReset {
        stream_id: stream, error: ErrorCode::ProtocolError, ..
        }) if stream.id() == id
        ));
        server.transfer().drain(usize::MAX);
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
            .streams()
            .headers()
            .respond(id, RESPONSE_OK, Boundary::More)
            .expect("response");
        server.transfer().drain(usize::MAX);
        let credit = server.status().flow().send_window();
        let body = Shared::try_copy(&RETAINED_BODY).expect("body owner");
        let key = server
            .status()
            .streams()
            .get(id)
            .map(|(key, _)| key)
            .expect("active stream");
        let sent = {
            let mut retained = body.try_clone().expect("retained body");
            Writer::try_parts(&mut server, key, &[], &mut retained, 0, Boundary::More)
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
        let event = Session::new(&mut server)
            .try_event()
            .expect("decode reset")
            .expect("reset event");
        let retired = match event {
            Event::StreamReset { retired, .. } => retired,
            _ => None,
        }
        .expect("retained output retirement");
        assert_eq!(retired.charge.logical_bytes, RETAINED_BODY.len());
        assert!(server.status().flow().send_window() == credit);
        assert!(server.next_event().is_none());
    }
}
