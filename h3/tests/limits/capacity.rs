use dope_quic::errors::Code;
use sark_core::{http::field::metadata::block, literal};
use sark_h3::VarInt;

use crate::common::{
    conn::{
        Connection as _,
        build::{self, Fields as _},
        next_event,
    },
    field::entry,
    message::{
        capacity::{Capacity as _, Request},
        promise::{Authority, Push as _},
    },
    stream::Stream as _,
};

use std::num::NonZero;

use dope_quic::wire::stream::Id;
use o3::{buffer::segments, depot::queue::group, mem::credit};
use sark_core::http::field::metadata::section::rules::{RejectPush, RetainRaw};
use sark_core::{manifold::stream::Boundary, route::fault::Full};
use sark_h3::{
    conn::{
        Connection, Error,
        event::{Event, Frame, Phase, Role, Site, Violation},
        io,
        io::{Receive, Send},
        options::{Config, Ingress, Streams, plan},
    },
    frame::{Payload, STREAM_TYPE_CONTROL, TYPE_DATA, TYPE_HEADERS, TYPE_SETTINGS},
    qpack::encoder::Encoder,
    stream::UniType,
};

#[test]
fn reuses_bounded_queues() {
    let mut events = Connection::<_, _, block::Plan>::try_bounded().expect("capacity connection");
    let result = Receive::new(&mut events).stop(Id::ZERO, None, Code::from_u16(1));
    assert!(result.is_ok(), "first stop must fit the event queue");
    let stop =
        Receive::new(&mut events).stop(Id::new(4).expect("stream ID"), None, Code::from_u16(1));
    assert!(
        matches!(stop, Err((Error::EventCapacity { len: 1, capacity: 1 }, charge)) if charge.is_empty()),
        "full event queue rejects the stop"
    );
    assert!(next_event(&mut events).expect("capacity event").is_some());
    let result =
        Receive::new(&mut events).stop(Id::new(4).expect("stream ID"), None, Code::from_u16(1));
    assert!(
        result.is_ok(),
        "second stop must reuse the drained event queue"
    );

    let mut writes = Connection::<_, _, block::Plan>::try_bounded().expect("capacity connection");
    (Send::new(&mut writes).data(Id::ZERO, b"a", Boundary::More))
        .expect("capacity fixture satisfies its declared invariants");
    assert!(
        Send::new(&mut writes).data(Id::ZERO, b"b", Boundary::More)
            == Err(Error::QueueRegular(Full {
                used: 1,
                added: 1,
                limit: 1,
            }))
    );
    assert!(
        (writes.events().poll_write())
            .expect("capacity fixture satisfies its declared invariants")
            .is_some()
    );
    (Send::new(&mut writes).data(Id::ZERO, b"c", Boundary::More))
        .expect("capacity fixture satisfies its declared invariants");

    let mut critical = Connection::<_, _, block::Plan>::try_bounded().expect("capacity connection");
    Send::new(&mut critical)
        .data(Id::ZERO, b"a", Boundary::More)
        .expect("regular slot occupied");
    (critical.control().open(Id::new(3).expect("stream ID")))
        .expect("capacity fixture satisfies its declared invariants");
    assert!(matches!(
        critical
            .control()
            .open_encoder(Id::new(7).expect("stream ID")),
        Err(Error::Egress(group::Error::Entries(credit::Error {
            requested: NonZero::<usize>::MIN,
            available: 0,
        })))
    ));
    assert!(
        (critical.events().poll_write())
            .expect("capacity fixture satisfies its declared invariants")
            .is_some()
    );
    (critical
        .control()
        .open_encoder(Id::new(7).expect("stream ID")))
    .expect("capacity fixture satisfies its declared invariants");
}

#[test]
fn request_boundaries() {
    for (split, body) in [
        (false, None),
        (false, Some(b"body".as_slice())),
        (false, Some(b"same-wire")),
        (true, Some(b"same-wire")),
        (true, None),
    ] {
        let mut conn = Connection::<_, _, block::Plan>::try_bounded().expect("connection");
        let parts = if split { &[][..] } else { body.as_slice() };
        let wire = Request(parts).try_encode().expect("request");
        let end = if split { Boundary::More } else { Boundary::End };
        Receive::new(&mut conn)
            .append(Id::ZERO, wire, end)
            .expect("request");
        headers(
            &mut conn,
            Id::ZERO,
            if split || body.is_some() {
                Boundary::More
            } else {
                Boundary::End
            },
        );
        if split {
            let mut wire = Vec::new();
            if let Some(bytes) = body {
                Payload::encode(TYPE_DATA, bytes, &mut wire).expect("data");
            }
            Receive::new(&mut conn)
                .append(Id::ZERO, wire, Boundary::End)
                .expect("finish");
        }
        if let Some(bytes) = body {
            assert!(
                matches!(next_event(&mut conn).expect("data"), Some(Event::Data { message, data })
                if message.stream_id() == Id::ZERO.into() && message.boundary() == Boundary::End
                && data.iter().flat_map(IntoIterator::into_iter).flatten().eq(bytes))
            );
        } else if split {
            assert!(matches!(next_event(&mut conn).expect("fin"),
                Some(Event::Finished { stream_id }) if stream_id == Id::ZERO.into()));
        }
        assert!(next_event(&mut conn).expect("drained").is_none());
    }
}

#[test]
fn bounded_step() {
    let control = Id::new(2).expect("control");
    for (id, end) in [(Id::ZERO, Boundary::End), (control, Boundary::More)] {
        let mut wire = if id == control {
            build::try_settings(&[]).expect("settings")
        } else {
            Vec::new()
        };
        Payload::encode(VarInt::from_u8(0x21), &[], &mut wire).expect("extension");
        if id == Id::ZERO {
            Payload::encode(VarInt::from_u8(0x22), &[], &mut wire).expect("extension");
            wire.extend_from_slice(&Request(&[]).try_encode().expect("headers"));
        }
        let mut conn = Connection::<_, _, block::Plan>::try_bounded().expect("connection");
        Receive::new(&mut conn)
            .append(id, wire, end)
            .expect("input");
        if id == control {
            assert!(matches!(
                conn.events().poll_token(),
                Ok(io::Step::Item(Event::Settings(_)))
            ));
        }
        assert!(matches!(conn.events().poll_token(), Ok(io::Step::More)));
        if id == control {
            assert!(
                matches!(conn.events().poll_credit(), Ok(Some((stream, 0, io::Resume::Ready))) if stream == id)
            );
        } else {
            assert!(
                matches!(conn.events().poll_token(), Ok(io::Step::Item(Event::Headers { message, .. }))
                if message.boundary() == Boundary::End)
            );
        }
        assert!(matches!(conn.events().poll_token(), Ok(io::Step::Idle)));
    }
}

#[test]
fn ready_streams_rotate() {
    let mut conn = (Connection::<_, _, block::Plan>::with_config(Config {
        streams: Streams { capacity: 2 },
        ingress: Ingress {
            event_capacity: 1,
            ..Ingress::default()
        },
        ..Config::default()
    }))
    .expect("capacity fixture satisfies its declared invariants");
    (Receive::new(&mut conn).append(
        Id::ZERO,
        Request(&[b"a", b"b"]).try_encode().expect("capacity data"),
        Boundary::End,
    ))
    .expect("capacity fixture satisfies its declared invariants");
    (Receive::new(&mut conn).append(
        Id::new(4).expect("stream ID"),
        Request(&[]).try_encode().expect("capacity headers"),
        Boundary::End,
    ))
    .expect("capacity fixture satisfies its declared invariants");

    headers(&mut conn, Id::ZERO, Boundary::More);
    assert!(
        matches!(next_event(&mut conn).expect("capacity event"), Some(Event::Data { message, data })
            if message.stream_id() == Id::ZERO.into() && data.iter().flat_map(IntoIterator::into_iter).flatten().copied().eq(b"a".iter().copied()))
    );
    headers(&mut conn, Id::new(4).expect("stream ID"), Boundary::End);
    assert!(
        matches!(next_event(&mut conn).expect("capacity event"), Some(Event::Data { message, data })
            if message.stream_id() == Id::ZERO.into()
                && data.iter().flat_map(IntoIterator::into_iter).flatten().copied().eq(b"b".iter().copied())
                && matches!(message.boundary(), Boundary::End))
    );
    assert!(next_event(&mut conn).expect("capacity event").is_none());
}

#[test]
fn push_is_atomic() {
    let mut block = Vec::new();
    let mut encoder = Encoder::new();
    (encoder.encode(3, [literal!(entry(b":status", b"200"))], &mut block))
        .expect("capacity fixture satisfies its declared invariants");
    let mut wire = VarInt::ZERO.try_stream(&[]).expect("push stream prefix");
    Payload::encode(TYPE_HEADERS, &block, &mut wire).expect("capacity frame");
    Payload::encode(TYPE_DATA, b"push-body", &mut wire).expect("capacity frame");

    let mut conn = plan::Config::new(Config::single())
        .expect("capacity configuration")
        .build::<RetainRaw, Authority, block::Response>()
        .expect("capacity fixture satisfies its declared invariants");
    conn.allow_push(Role::Client, 0).expect("push grant");
    Send::new(&mut conn)
        .headers(Id::ZERO, Authority, Boundary::End)
        .expect("originating GET request");
    assert!(
        conn.events()
            .poll_write()
            .expect("request output")
            .is_some()
    );
    let mut origin = Vec::new();
    Payload::encode(TYPE_HEADERS, &block, &mut origin).expect("origin response");
    origin.extend(
        VarInt::ZERO
            .try_promise(&Authority.try_block().expect("promised GET"))
            .expect("push promise"),
    );
    Receive::new(&mut conn)
        .append(Id::ZERO, origin, Boundary::End)
        .expect("finished origin and promise");
    assert!(matches!(
        next_event(&mut conn).expect("origin response"),
        Some(Event::Headers { .. })
    ));
    assert!(matches!(
        next_event(&mut conn).expect("accepted promise"),
        Some(Event::PushPromise { push_id: 0, .. })
    ));
    (Receive::new(&mut conn).append(Id::new(3).expect("stream ID"), wire, Boundary::End))
        .expect("capacity fixture satisfies its declared invariants");

    assert!(
        matches!(next_event(&mut conn).expect("capacity event"), Some(Event::PushHeaders {
            message,
            push_id: 0,
            ..
        }) if message.stream_id() == Id::new(3).expect("stream ID").into() && message.boundary() == Boundary::More)
    );
    assert!(
        matches!(next_event(&mut conn).expect("capacity event"), Some(Event::PushData {
            message,
            push_id: 0,
            data,
        }) if message.stream_id() == Id::new(3).expect("stream ID").into()
            && matches!(message.boundary(), Boundary::End)
            && data.iter().flat_map(IntoIterator::into_iter).flatten().copied().eq(b"push-body".iter().copied()))
    );
    assert!(next_event(&mut conn).expect("capacity event").is_none());
}

#[test]
fn resume_reports_error() {
    let mut wire = Request(&[]).try_encode().expect("capacity headers");
    Payload::encode(TYPE_SETTINGS, &[], &mut wire).expect("capacity frame");
    let mut conn = Connection::<_, _, block::Plan>::try_bounded().expect("capacity connection");

    (Receive::new(&mut conn).append(Id::ZERO, wire, Boundary::End))
        .expect("capacity fixture satisfies its declared invariants");
    headers(&mut conn, Id::ZERO, Boundary::More);
    assert!(
        matches!(next_event(&mut conn), Err(error) if error == Error::FrameUnexpected(Violation::Receive(Frame {
            stream_id: 0,
            kind: TYPE_SETTINGS.get(),
            role: Role::Server,
            site: Site::Request(Phase::Headers),
        })))
    );
}

#[test]
fn stream_slots_are_reused() {
    let mut config = Config::single();
    config.streams.capacity = 4;
    config.ingress.retained_segments = 1;
    config.ingress.retained_bytes = 3;
    let mut conn = Connection::<_, _, block::Plan>::with_config(config).expect("connection");
    Receive::new(&mut conn)
        .append(Id::ZERO, &[], Boundary::More)
        .expect("empty stream");
    for raw in [4, 8] {
        Receive::new(&mut conn)
            .append(Id::new(raw).expect("stream"), &[0x40], Boundary::More)
            .expect("partial varint");
    }
    assert_eq!(
        Receive::new(&mut conn).append(Id::new(12).expect("stream"), &[0x40], Boundary::End),
        Err(Error::SegmentPush(segments::Error::SegmentCap(
            credit::Error {
                requested: NonZero::<usize>::MIN,
                available: 0,
            }
        )))
    );
    let next = Id::new(16).expect("stream");
    assert_eq!(
        Receive::new(&mut conn).append(next, &[0x40], Boundary::More),
        Err(Error::StreamCapacity {
            stream_id: next.get(),
            active: 4,
            capacity: 4,
        })
    );
    let result = Receive::new(&mut conn).reset(Id::ZERO, None, Code::from_u16(0));
    assert!(result.is_ok(), "reset must retire the resident stream");
    assert!(
        matches!(next_event(&mut conn).expect("capacity event"), Some(Event::Reset { stream_id, .. }) if stream_id == Id::ZERO.into())
    );
    Receive::new(&mut conn)
        .append(next, &[], Boundary::More)
        .expect("reuse after reset");
}

#[test]
fn critical_is_singleton() {
    let mut conn = Connection::<_, _, block::Plan>::try_bounded().expect("capacity connection");
    let kind = STREAM_TYPE_CONTROL.pack();
    (Receive::new(&mut conn).append(
        Id::new(2).expect("stream ID"),
        kind.as_ref(),
        Boundary::More,
    ))
    .expect("capacity fixture satisfies its declared invariants");
    let reset =
        Receive::new(&mut conn).reset(Id::new(2).expect("stream ID"), None, Code::from_u16(0));
    assert!(
        matches!(reset, Err((Error::ClosedCriticalStream(2), charge)) if charge.is_empty()),
        "critical stream cannot reset"
    );
    assert!(
        Receive::new(&mut conn).append(
            Id::new(6).expect("stream ID"),
            kind.as_ref(),
            Boundary::More
        ) == Err(Error::CriticalExists {
            kind: UniType::Control,
            existing: 2,
            attempted: 6,
        })
    );
}

fn headers(
    conn: &mut Connection<'_, RetainRaw, RejectPush, block::Plan>,
    stream: Id,
    boundary: Boundary,
) {
    let event = next_event(conn)
        .expect("capacity event")
        .expect("request headers event is present");
    assert!(matches!(&event, Event::Headers {
        message, ..
    } if message.stream_id() == stream.into() && message.boundary() == boundary));
}
