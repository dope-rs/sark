use std::{num::NonZero, ops::ControlFlow};

use crate::common::{
    capacity::{Fragments, RESPONSE_OK, RETAINED_BODY, Upload},
    headers,
    hpack::{Fields, GET},
    protocol::{Session, session::Wire},
};
use o3::buffer::storage::Shared;
use sark_core::http::field::metadata::block::Response;
use sark_core::manifold::{client::io, stream::Boundary};
use sark_h2::{
    conn::{
        config::Config,
        event::Event,
        machine::{Connection, streams::Writer},
    },
    frame::numbers::ErrorCode,
};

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
fn retires_on_bad_trailers() {
    let block = Fields::new(&GET).try_encode().expect("invalid trailers");
    for chunk in [block.len(), 1] {
        for pressure in [true, false] {
            let mut config = Config::default();
            if pressure {
                config.outbound_capacity = 63;
            }
            let (_, mut server, id) = Upload::new(config).try_connect().expect("upload");
            let held = if pressure {
                for _ in 0..3 {
                    server.ping([0; 8]).expect("fill output");
                }
                None
            } else {
                let (key, _) = server.state().streams().get(id).expect("active upload");
                server
                    .egress()
                    .respond_key(key, RESPONSE_OK, Boundary::More)
                    .expect("response");
                server.consume(usize::MAX);
                let credit = server.state().flow().send_window();
                let body = Shared::try_copy(&RETAINED_BODY).expect("body owner");
                let mut part = body.try_clone().expect("retained body");
                let sent =
                    Writer::try_parts(server.egress(), key, &[], &mut part, 0, Boundary::More)
                        .expect("retained body");
                assert!(
                    matches!(sent, ControlFlow::Continue(count) if count == RETAINED_BODY.len())
                );
                Some((body, credit))
            };
            let frames = Fragments::new(id, Boundary::End, &block)
                .try_split(NonZero::new(chunk).expect("fragment"))
                .expect("headers");
            let (last, start) = frames.split_last().expect("last fragment");
            for frame in start {
                let _ = server.ingress().ingest(frame).expect("continuation prefix");
            }
            if let Some((body, credit)) = held {
                let _ = server.ingress().ingest(last).expect("reject trailers");
                assert!(
                    Session::new(&mut server)
                        .try_next()
                        .expect("pending reset")
                        .is_some()
                );
                assert_eq!(server.state().streams().active_len(), 0);
                assert!(server.has_event());
                let Some(Event::StreamReset {
                    retired: Some(retired),
                    ..
                }) = Session::new(&mut server).try_event().expect("reset")
                else {
                    panic!("missing retained output");
                };
                assert_eq!(retired.charge.logical, body.len());
                assert!(server.state().flow().send_window() == credit);
            } else {
                let result = if start.is_empty() {
                    let mut bytes = last.as_slice();
                    let result = server.ingress().borrow(&mut bytes);
                    assert!(bytes.is_empty());
                    result
                } else {
                    server.ingress().ingest(last)
                };
                assert!(result.is_err_and(|error| error.is_pressure()));
                assert!(server.is_blocked());
                assert!(server.state().streams().get(id).is_none());
                assert!(matches!(
                    Session::new(&mut server).try_event().expect("reset"),
                    Some(Event::StreamReset { stream_id: stream, error: ErrorCode::ProtocolError, .. }) if stream.id() == id
                ));
                server.consume(usize::MAX);
                let _ = server.ingress().resume().expect("resume after reset");
            }
            assert!(server.next_event().is_none());
        }
    }
}
