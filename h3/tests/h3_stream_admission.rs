use std::time::{Duration, Instant};

use dope_quic::{errors::Code, wire::stream::Id};
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    VarInt,
    conn::{
        Connection, Error,
        event::{Event, Role},
        io::{Receive, Send, Step},
        options::{self, plan},
        push,
    },
    frame::{self, ErrorCode, Payload},
    link::Pump,
    manifold::{self, Session},
    qpack::encoder::Encoder,
};
use sark_http::field::metadata::block;
use sark_http::field::metadata::{section::rules, strings::Encoding};
use sark_http::literal;

use crate::common::{
    conn::{bridge::Pair, build::Fields as _, next_event},
    field::entry,
    ledger::owner::Held,
    message::promise::{Authority, Push as _},
    stream::Stream as _,
};

pub mod common;

#[test]
fn server_bidi_admission() {
    let headers = [literal!(entry(b":status", b"200"))]
        .try_headers()
        .expect("response headers");
    let mut config = options::Config::default();
    config.streams.capacity = 1;
    config.ingress.retained_bytes = headers.len();
    let mut conn = Connection::<_, _, block::Response>::with_config(config).expect("connection");
    let append = Receive::new(&mut conn).append(
        Id::new(1).expect("server stream"),
        &headers,
        Boundary::More,
    );
    let mut peer = Held::default();
    peer.finished.insert(5);
    let finish = Pump::new(&mut peer, &mut conn).event(Id::new(5).expect("server stream"));
    for (raw, result) in [(1, append), (5, finish)] {
        let error = Error::RequestStream { stream_id: raw };
        assert_eq!(error.code::<false>(), ErrorCode::StreamCreation);
        assert_eq!(result, Err(error), "server-initiated bidirectional stream");
    }
    let reset =
        Receive::new(&mut conn).reset(Id::new(9).expect("server stream"), None, Code::from_u16(0));
    let stop =
        Receive::new(&mut conn).stop(Id::new(13).expect("server stream"), None, Code::from_u16(0));
    for (raw, result) in [(9, reset), (13, stop)] {
        let error = Error::RequestStream { stream_id: raw };
        assert_eq!(error.code::<false>(), ErrorCode::StreamCreation);
        assert_eq!(result, Err((error, Default::default())));
    }
    assert!(next_event(&mut conn).expect("no events").is_none());
    Send::new(&mut conn)
        .headers(Id::ZERO, Authority, Boundary::End)
        .expect("request method");
    Receive::new(&mut conn)
        .append(Id::ZERO, &headers, Boundary::End)
        .expect("rejected streams retain no capacity or receive budget");
}

#[test]
fn empty_request_fin() {
    let mut conn = Connection::<_, _, block::Plan>::new().expect("server");
    let mut peer = Held::default();
    peer.finished.insert(0);
    assert_eq!(
        Pump::new(&mut peer, &mut conn).event(Id::ZERO),
        Err(Error::MessageMissing { stream_id: 0 })
    );
}

#[test]
fn final_data_epoch() {
    let mut wire = Authority.try_headers().expect("request HEADERS");
    for _ in 0..31 {
        Payload::encode(VarInt::from_u8(0x21), &[], &mut wire).expect("ignored frame");
    }
    Payload::encode(frame::TYPE_DATA, b"x", &mut wire).expect("DATA");
    for together in [true, false] {
        let Pair {
            mut server,
            mut client,
            mut space,
        } = Pair::try_new().expect("QUIC pair");
        let mut config = options::Config::default();
        config.qpack.decoder.blocked_streams = 1;
        let mut h3 = Session::<_, block::Plan>::with_config(config).expect("server");
        let id = client.access(|mut scope| {
            let stream = scope.sender().open_bidi().expect("request stream").send();
            scope.sender().send(stream, &wire).expect("request bytes");
            if together {
                scope.sender().finish(stream).expect("DATA with FIN");
            }
            stream.id()
        });
        let now = client.view().send_at(Instant::now());
        Pair::try_send(&mut space, &mut client, &mut server, now).expect("request transfer");
        server.access(|mut scope| {
            let mut readable = 0;
            while let Some(item) = scope.receiver().poll_event() {
                let note = manifold::Notification::from(item);
                h3.ingress().ingest(&mut scope, note).expect("ingress");
                if let manifold::Event::Readable { stream_id: stream } = note.event() {
                    assert_eq!(stream, id);
                    readable += 1;
                    if together {
                        h3.ingress()
                            .ingest(&mut scope, note)
                            .expect("covered FIN with last DATA credit outstanding");
                    }
                }
            }
            assert_eq!(readable, 1);
        });
        if !together {
            client.access(|mut scope| {
                let stream = scope.registry().resolve_send(id).expect("sender");
                scope.sender().finish(stream).expect("separate FIN");
            });
            let now = client.view().send_at(now + Duration::from_millis(1));
            Pair::try_send(&mut space, &mut client, &mut server, now).expect("FIN transfer");
            Pair::try_receive(&mut h3, &mut server)
                .expect("first FIN with DATA credit outstanding");
        }
        server.access(|mut scope| {
            let mut ingress = h3.ingress();
            assert!(matches!(
                ingress.consume(&mut scope, |event| matches!(event, Event::Headers { message, .. }
                    if message.stream_id() == id && message.boundary() == Boundary::More))
                    .expect("HEADERS"),
                Step::Item(true)
            ));
            let edge = if together { Boundary::End } else { Boundary::More };
            assert!(matches!(
                ingress.consume(&mut scope, |event| matches!(event, Event::Data { message, data: Some(data) }
                    if message.stream_id() == id && message.boundary() == edge && data.len().get() == 1))
                    .expect("DATA"),
                Step::Item(true)
            ));
            if !together {
                assert!(matches!(
                    ingress.consume(&mut scope, |event| matches!(event, Event::Finished { stream_id: stream } if *stream == id))
                        .expect("separate FIN"),
                    Step::Item(true)
                ));
            }
            assert!(matches!(
                ingress.consume(&mut scope, Event::stream_id).expect("single completion"),
                Step::Idle
            ));
        });
    }
}

#[test]
fn ordinal_wrap() {
    let mut config = options::Config::default();
    config.streams.capacity = 2;
    let mut conn = Connection::<_, _, block::Plan>::with_config(config).expect("connection");
    let second = Id::new(4096).expect("wrapped ordinal");
    let third = Id::new(8192).expect("next wrap");
    for id in [Id::ZERO, second] {
        Receive::new(&mut conn)
            .append(id, &[], Boundary::More)
            .expect("distinct row");
    }
    assert_eq!(
        Receive::new(&mut conn).append(third, &[], Boundary::More),
        Err(Error::StreamCapacity {
            stream_id: third.get(),
            active: 2,
            capacity: 2,
        })
    );
    assert_eq!(
        Receive::new(&mut conn).reset(second, Some(Id::ZERO.into()), Code::ZERO),
        Err((
            Error::TokenMismatch {
                expected: second.get(),
                actual: 0,
            },
            Default::default(),
        ))
    );
    Receive::new(&mut conn)
        .reset(second, Some(second.into()), Code::ZERO)
        .expect("release overflow row");
    Receive::new(&mut conn)
        .append(third, &[], Boundary::More)
        .expect("reuse overflow row");
    assert_eq!(
        Receive::new(&mut conn).reset(Id::ZERO, Some(third.into()), Code::ZERO),
        Err((
            Error::TokenMismatch {
                expected: 0,
                actual: third.get(),
            },
            Default::default(),
        ))
    );
}

#[test]
fn push_id_retirement() {
    let headers = [literal!(entry(b":status", b"200"))]
        .try_headers()
        .expect("response headers");
    let prefix = VarInt::MAX_VALUE.try_stream(&[]).expect("push prefix");
    let promise = VarInt::MAX_VALUE
        .try_promise(&Authority.try_block().expect("promised request"))
        .expect("promise");
    for (boundary, reset) in [
        (Boundary::More, false),
        (Boundary::End, false),
        (Boundary::More, true),
    ] {
        let mut conn =
            Connection::<_, _, block::Response>::with_push::<Authority>().expect("connection");
        conn.allow_push(Role::Client, VarInt::MAX)
            .expect("push grant");
        Receive::new(&mut conn)
            .append(Id::ZERO, &promise, Boundary::More)
            .expect("promise before fragmented stream");
        assert!(matches!(
            next_event(&mut conn).expect("promise event"),
            Some(Event::PushPromise {
                push_id: VarInt::MAX,
                ..
            })
        ));
        let id = Id::new(3).expect("push stream");
        for fragment in prefix.chunks(1) {
            Receive::new(&mut conn)
                .append(id, fragment, Boundary::More)
                .expect("fragmented push prefix");
        }
        Receive::new(&mut conn)
            .append(id, &headers, boundary)
            .expect("admitted push continuation");
        assert!(matches!(
            next_event(&mut conn).expect("push headers"),
            Some(Event::PushHeaders {
                push_id: VarInt::MAX,
                ..
            })
        ));
        if reset {
            assert!(
                Receive::new(&mut conn)
                    .reset(id, None, Code::from_u16(0))
                    .is_ok()
            );
        }
        let result = Receive::new(&mut conn).append(
            Id::new(7).expect("second push stream"),
            &prefix,
            Boundary::More,
        );
        let error = Error::Push(push::Error::Duplicate {
            push_id: VarInt::MAX,
        });
        assert_eq!(error.code::<false>(), ErrorCode::Id);
        assert_eq!(result, Err(error), "push id reuse");
    }
}

fn assert_push(
    conn: &mut Connection<'_, rules::RetainRaw, Authority, block::Response>,
    headers: &[u8],
) {
    Receive::new(conn)
        .append(
            Id::new(3).expect("push stream"),
            VarInt::ZERO.try_stream(headers).expect("push response"),
            Boundary::End,
        )
        .expect("first push");
    assert!(matches!(
        next_event(conn).expect("push headers"),
        Some(Event::PushHeaders { push_id: 0, .. })
    ));
}

#[test]
fn push_history_capacity() {
    let headers = [literal!(entry(b":status", b"200"))]
        .try_headers()
        .expect("response headers");
    let mut config = options::Config::default();
    config.streams.capacity = 1;
    let mut conn = plan::Config::new(config)
        .expect("config")
        .build::<rules::RetainRaw, Authority, block::Response>()
        .expect("connection");
    conn.allow_push(Role::Client, 1).expect("push grant");
    Send::new(&mut conn)
        .headers(Id::ZERO, Authority, Boundary::End)
        .expect("parent request");
    Receive::new(&mut conn)
        .append(Id::ZERO, &headers, Boundary::More)
        .expect("parent response");
    let promise = VarInt::ZERO
        .try_promise(&Authority.try_block().expect("promised request"))
        .expect("promise");
    Receive::new(&mut conn)
        .append(Id::ZERO, promise, Boundary::End)
        .expect("parent completion");
    assert!(matches!(
        next_event(&mut conn).expect("parent headers"),
        Some(Event::Headers { .. })
    ));
    assert!(matches!(
        next_event(&mut conn).expect("promise event"),
        Some(Event::PushPromise { push_id: 0, .. })
    ));
    assert_push(&mut conn, &headers);
    let result = Receive::new(&mut conn).append(
        Id::new(7).expect("second push stream"),
        VarInt::from_u8(1).try_stream(&[]).expect("push prefix"),
        Boundary::More,
    );
    let error = Error::Push(push::Error::Capacity {
        push_id: 1,
        capacity: 1,
    });
    assert_eq!(error.code::<false>(), ErrorCode::ExcessiveLoad);
    assert_eq!(result, Err(error), "connection push history capacity");
}

#[test]
fn repeated_push_promises() {
    let promise = VarInt::ZERO
        .try_promise(&Authority.try_block().expect("promised request"))
        .expect("promise");
    let mut conn = Connection::with_push::<Authority>().expect("connection");
    conn.allow_push(Role::Client, 0).expect("push grant");
    for raw in [0, 4, 8] {
        if raw == 8 {
            let headers = [literal!(entry(b":status", b"200"))]
                .try_headers()
                .expect("response headers");
            assert_push(&mut conn, &headers);
        }
        Receive::new(&mut conn)
            .append(
                Id::new(raw).expect("request stream"),
                &promise,
                Boundary::More,
            )
            .expect("repeated promise");
        assert!(matches!(
            next_event(&mut conn).expect("promise event"),
            Some(Event::PushPromise { push_id: 0, .. })
        ));
    }
}

#[test]
fn promise_fields_match() {
    let mut kept =
        Connection::<_, _, block::Response>::with_push::<Authority>().expect("connection");
    let mut skipped = plan::Config::new(Default::default())
        .expect("plan")
        .build::<rules::Discard, Authority, block::Response>()
        .expect("connection");
    kept.allow_push(Role::Client, 0).expect("push grant");
    skipped.allow_push(Role::Client, 0).expect("push grant");
    for (raw, encoding, value) in [
        (0, Encoding::Plain, b"original".as_slice()),
        (4, Encoding::Huffman, b"original".as_slice()),
        (8, Encoding::Huffman, b"changed".as_slice()),
    ] {
        let stream = Id::new(raw).expect("request stream");
        let tag = entry(b"x-tag", value).expect("field");
        let mut block = Vec::new();
        let mut encoder = Encoder::new();
        encoder.set_encoding(encoding);
        encoder
            .encode(raw, (Authority, [tag]), &mut block)
            .expect("field section");
        let wire = VarInt::ZERO.try_promise(&block).expect("promise");
        let results = [
            Receive::new(&mut kept).append(stream, &wire, Boundary::More),
            Receive::new(&mut skipped).append(stream, wire, Boundary::More),
        ];
        if raw == 8 {
            let mismatch = Error::Push(push::Error::Mismatch { push_id: 0 });
            assert_eq!(mismatch.code::<false>(), ErrorCode::GeneralProtocol);
            for result in results {
                assert_eq!(result.as_ref().err(), Some(&mismatch));
            }
        } else {
            for result in results {
                result.expect("same decompressed fields");
            }
            assert!(matches!(
                next_event(&mut kept).expect("retained promise"),
                Some(Event::PushPromise { push_id: 0, head, .. }) if head.fields().get(b"x-tag") == Some(value)
            ));
            assert!(matches!(
                next_event(&mut skipped).expect("discarded promise"),
                Some(Event::PushPromise { push_id: 0, .. })
            ));
        }
    }
    assert!(
        next_event(&mut kept)
            .expect("no mismatched event")
            .is_none()
    );
    assert!(
        next_event(&mut skipped)
            .expect("no mismatched event")
            .is_none()
    );
}

#[test]
fn stream_before_promise() {
    let mut fields = Authority::FIELDS;
    fields[0] = literal!(entry(b":method", b"HEAD"));
    let block = fields.try_block().expect("promised HEAD request");
    let promise = VarInt::ZERO.try_promise(&block).expect("promise");
    let headers = [
        literal!(entry(b":status", b"200")),
        literal!(entry(b"content-length", b"42")),
    ]
    .try_headers()
    .expect("HEAD response headers");
    let id = Id::new(3).expect("push stream");
    for reset in [false, true] {
        let mut conn =
            Connection::<_, _, block::Response>::with_push::<Authority>().expect("connection");
        conn.allow_push(Role::Client, 0).expect("push grant");
        Receive::new(&mut conn)
            .append(
                id,
                VarInt::ZERO.try_stream(&headers).expect("push response"),
                Boundary::End,
            )
            .expect("push before promise");
        assert!(Receive::new(&mut conn).is_blocked(id));
        assert!(
            next_event(&mut conn)
                .expect("wait for promised method")
                .is_none()
        );
        if reset {
            Receive::new(&mut conn)
                .reset(id, None, Code::from_u16(0))
                .expect("reset before promise");
            assert!(matches!(
                next_event(&mut conn).expect("reset event"),
                Some(Event::Reset { .. })
            ));
        }
        for raw in [0, 4] {
            Receive::new(&mut conn)
                .append(
                    Id::new(raw).expect("request stream"),
                    &promise,
                    Boundary::More,
                )
                .expect("identical promises before wake");
        }
        for _ in 0..2 {
            assert!(matches!(
                next_event(&mut conn).expect("promise event"),
                Some(Event::PushPromise { push_id: 0, .. })
            ));
        }
        if !reset {
            assert!(matches!(
                next_event(&mut conn).expect("HEAD push without DATA"),
                Some(Event::PushHeaders { push_id: 0, .. })
            ));
        }
        assert!(
            next_event(&mut conn)
                .expect("single wake and no retired push")
                .is_none()
        );
    }
}
