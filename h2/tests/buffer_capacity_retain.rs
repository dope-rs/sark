use std::{num::NonZero, ops::ControlFlow, pin::Pin, ptr};

use sark_h2::conn::{config::capacity, event::Event};

pub mod common;

use o3::{
    base::cell::region,
    buffer::{hold, pool::Pool, resident, storage},
};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        Error,
        config::{Config, Validated},
        machine::Connection,
    },
    frame::numbers::ErrorCode,
    hpack::encode::Encoder,
};
use sark_http::field::metadata::block::{Plan, Response};
use sark_http::{
    field::metadata::{map::record::Entry, section::rules},
    preface::CLIENT,
};

use crate::common::{
    capacity::{Fragments, POST, Upload},
    protocol::{Session, session::Frame},
    retain::Frames,
};

#[test]
fn resident_append() {
    let mut domain = resident::Domain::new();
    region::Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let budget = domain
            .get_mut()
            .try_budget(CLIENT.len(), token.proof())
            .expect("preface budget");
        let plan = Validated::new(Config::default()).expect("server config");
        let mut server: Connection<Plan, rules::RetainRaw, storage::Shared<resident::State<'_>>> =
            plan.open().expect("server");
        let _ = server.ingress().ingest(&[]).expect("empty unbound resume");
        let error = server
            .ingress()
            .ingest(&CLIENT[..4])
            .expect_err("unbound copy");
        assert_eq!(error, Error::Authority(resident::BindError::Unbound));
        assert!(!error.is_pressure());
        server
            .ingress()
            .try_bind(budget)
            .expect("bind copy authority");
        let _ = server
            .ingress()
            .ingest(&CLIENT[..4])
            .expect("partial preface");
        assert_eq!(budget.resident(), 4);
        let _ = server
            .ingress()
            .ingest(&CLIENT[4..])
            .expect("complete preface");
        assert_eq!(budget.resident(), 0);
        let error = server
            .ingress()
            .ingest(&[0; 25])
            .expect_err("append budget");
        assert!(!error.is_pressure());
        let cause = match error {
            Error::Resident(resident::AllocError::Budget(cause)) => Some(cause),
            _ => None,
        }
        .expect("exact append budget failure");
        let (required, left) = cause.into_parts();
        assert_eq!((required.get(), left), (25, CLIENT.len()));
        assert_eq!(budget.resident(), 0);
    });
}

#[test]
fn projection_retries() {
    let mut domain = resident::Domain::new();
    region::Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let budget = domain
            .get_mut()
            .try_budget(16_384 + 512, token.proof())
            .expect("copy headroom");
        let mut client = Connection::<Response>::try_new().expect("client");
        let stream = client
            .streams()
            .headers()
            .request(POST, Boundary::More)
            .expect("request");
        let plan = Validated::new(Config::default()).expect("server config");
        let mut server: Connection<Plan, rules::RetainRaw, storage::Shared<resident::State<'_>>> =
            plan.open().expect("server");
        server.ingress().try_bind(budget).expect("bind authority");
        let _ = server
            .ingress()
            .ingest(client.output().0)
            .expect("request head");
        Session::new(&mut server).try_drain().expect("drain input");
        let blocker = resident::Exact::try_copy(&budget, &[0; 512]).expect("transient owner");
        let input = resident::Exact::try_copy(&budget, &stream.record(None))
            .expect("input owner")
            .into_shared();
        let error = server
            .ingress()
            .ingest_owned(input)
            .expect_err("copy budget is occupied");
        assert!(!error.is_pressure());
        let cause = match error {
            Error::Resident(resident::AllocError::Budget(cause)) => Some(cause),
            _ => None,
        }
        .expect("exact projected copy budget failure");
        let (required, left) = cause.into_parts();
        assert_eq!((required.get(), left), (512, 0));
        assert!(server.next_event().is_none());
        assert_eq!(budget.resident(), 16_384 + 512);
        drop(blocker);

        let _ = server
            .ingress()
            .resume()
            .expect("explicit retry with copy headroom");
        let mut event = Session::new(&mut server)
            .try_next()
            .expect("decode DATA")
            .expect("DATA event");
        let data = match unsafe { event.get_mut() } {
            Event::Data {
                data,
                boundary: Boundary::More,
                ..
            } => Some(unsafe { ptr::read(data) }),
            _ => None,
        }
        .expect("one committed DATA frame");
        unsafe {
            event.finish::<false>(None);
        }
        Session::new(&mut server)
            .try_drain()
            .expect("discard record extension");
        assert_eq!(data.contiguous(), Some([b'x'; 512].as_slice()));
        assert!(server.next_event().is_none());
        assert_eq!(budget.resident(), 512);
        drop(data);
        assert_eq!(budget.resident(), 0);
    });
}

#[test]
fn scoped_copy_retries() {
    let mut domain = resident::Domain::new();
    region::Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let budget = domain
            .get_mut()
            .try_budget(8, token.proof())
            .expect("final DATA budget");
        let mut client = Connection::<Response>::try_new().expect("client");
        let stream = client
            .streams()
            .headers()
            .request(POST, Boundary::More)
            .expect("request");
        let plan = Validated::new(Config {
            payload_capacity: capacity::Payload::new(1, 1).expect("one payload permit"),
            ..Config::default()
        })
        .expect("server config");
        let mut server: Connection<Plan, rules::RetainRaw, storage::Shared<resident::State<'_>>> =
            plan.open().expect("server");
        server.ingress().try_bind(budget).expect("bind DATA budget");
        let _ = server
            .ingress()
            .ingest_owned(storage::Shared::<resident::State<'_>>::from(
                storage::Shared::try_copy(client.output().0).expect("request owner"),
            ))
            .expect("request head");
        Session::new(&mut server).try_drain().expect("drain input");
        server.transfer().drain(usize::MAX);

        let record = stream.record(None);
        let payload = &record[9..17];
        let wire = Frame::new(stream.into_u32(), payload)
            .try_data(Boundary::End)
            .expect("final DATA");
        let pool = Pool::try_new(1, 16_384).expect("receive owner");
        let owner = pool
            .try_copy(&wire)
            .expect("DATA fits owner")
            .expect("receive owner is vacant")
            .into_shared();
        let blocker = resident::Exact::try_copy(&budget, payload).expect("occupied budget");
        let active = server.status().streams().get(stream);
        let before = (
            server.status().flow().recv_window().value(),
            active
                .map(|(_, value)| value.recv_window())
                .expect("stream window")
                .value(),
            active.map(|(_, value)| value.state()),
        );
        let mut consumed = 0;
        // SAFETY: this server is bound to budget and owner stays live on both attempts.
        let error = unsafe {
            server
                .ingress()
                .borrow_scope(&owner, &budget, &mut consumed)
        }
        .expect_err("final copy exceeds occupied budget");
        assert!(!error.is_pressure());
        let cause = match error {
            Error::Hold(hold::Error::Resident(resident::AllocError::Budget(cause))) => Some(cause),
            _ => None,
        }
        .expect("exact scoped copy budget failure");
        let (required, left) = cause.into_parts();
        assert_eq!((required.get(), left), (8, 0));
        assert_eq!(consumed, 0);
        assert!(server.next_event().is_none());
        let active = server.status().streams().get(stream);
        assert_eq!(
            (
                server.status().flow().recv_window().value(),
                active
                    .map(|(_, value)| value.recv_window())
                    .expect("stream window")
                    .value(),
                active.map(|(_, value)| value.state()),
            ),
            before
        );
        assert_eq!(budget.resident(), 8);
        drop(blocker);
        assert_eq!(budget.resident(), 0);

        let _ = unsafe {
            server
                .ingress()
                .borrow_scope(&owner, &budget, &mut consumed)
        }
        .expect("retry with the same source and restored reservations");
        assert_eq!(consumed, wire.len());
        drop(owner);
        assert_eq!(pool.available(), 1);
        let mut event = Session::new(&mut server)
            .try_next()
            .expect("decode DATA")
            .expect("DATA event");
        let (key, data) = match unsafe { event.get_mut() } {
            Event::Data {
                stream_id: sid,
                data,
                boundary: Boundary::End,
            } => Some((*sid, unsafe { ptr::read(data) })),
            _ => None,
        }
        .expect("one committed final DATA event");
        unsafe {
            event.finish::<false>(Some(key));
        }
        assert_eq!(data.contiguous(), Some(payload));
        assert!(server.next_event().is_none());
        assert_eq!(server.status().flow().recv_window().value(), before.0 - 8);
        assert_eq!(
            server
                .status()
                .streams()
                .get(stream)
                .map(|(_, value)| value.recv_window())
                .expect("stream window")
                .value(),
            before.1 - 8
        );
        assert_eq!(budget.resident(), 8);
        drop(data);
        assert_eq!(budget.resident(), 0);
    });
}

#[test]
fn fragments_keep_capacity() {
    for config in [
        Config {
            inbound_capacity: 96,
            ..Config::default()
        },
        Config {
            payload_capacity: capacity::Payload::new(1, 1)
                .expect("configure one retained payload owner"),
            ..Config::default()
        },
    ] {
        let (_, mut server, id) = Upload::new(config).try_connect().expect("capacity fixture");
        let mut encoder = Encoder::try_new(4096).expect("HPACK encoder capacity");
        let mut block = Vec::new();
        encoder
            .try_encode(
                [Entry::new(
                    b"x-pressure",
                    b"abcdefghijklmnopqrstuvwxyz-abcdefghijklmnopqrstuvwxyz",
                )],
                &mut block,
            )
            .expect("HPACK table");
        let frames = Fragments::new(id, Boundary::End, &block)
            .try_split(NonZero::new(1).expect("fragment size"))
            .expect("header fragments");
        assert!(frames.len() > 6);
        assert!(frames.len() <= 1 + 64);
        for frame in frames {
            let _ = server
                .ingress()
                .ingest_owned(
                    storage::Shared::try_copy(&frame).expect("retain one fragmented trailer frame"),
                )
                .expect("ingest one retained trailer fragment");
        }
        let Some(Event::Trailers {
            stream_id: sid,
            boundary: Boundary::End,
            head,
        }) = Session::new(&mut server)
            .try_event()
            .expect("decode trailers")
        else {
            panic!("completed trailers");
        };
        assert_eq!(sid, id);
        assert!(head.fields().iter().any(|header| {
            header.name == b"x-pressure"
                && header.value == b"abcdefghijklmnopqrstuvwxyz-abcdefghijklmnopqrstuvwxyz"
        }));
    }
}

#[test]
fn data_retries_once() {
    let mut client = Connection::<Response>::try_new().expect("construct the data client");
    let id = client
        .streams()
        .headers()
        .request(POST, Boundary::More)
        .expect("capacity fixture");
    assert!(matches!(
        client.streams().try_send(id, b"one", Boundary::More),
        Ok(ControlFlow::Continue(3))
    ));
    assert!(matches!(
        client.streams().try_send(id, b"two", Boundary::End),
        Ok(ControlFlow::Continue(3))
    ));

    let mut server = Connection::<Plan>::with_config(Config {
        payload_capacity: capacity::Payload::new(1, capacity::Payload::default().headers())
            .expect("configure one retained data payload"),
        ..Config::default()
    })
    .expect("construct the pressured data server");
    let _ = server
        .ingress()
        .ingest(client.output().0)
        .expect("buffer upload");
    let first = loop {
        let mut event = Session::new(&mut server)
            .try_next()
            .expect("decode upload")
            .expect("upload event");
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
            break data;
        }
        event.discard();
    };
    let error = server.ingress().resume();
    assert!(
        error.as_ref().is_err_and(|error| {
            matches!(error, Error::PayloadFull { used: 1, limit: 1 })
                && error.code() == ErrorCode::EnhanceYourCalm
        }),
        "{error:?}"
    );
    assert!(first.chunks().flatten().eq(b"one".iter()));
    drop(first);
    let event = Session::new(&mut server)
        .try_next()
        .expect("retry DATA")
        .expect("retried DATA event");
    assert!(
        matches!(event.get(), Event::Data { data, boundary: Boundary::End, .. }
        if data.chunks().flatten().eq(b"two".iter()))
    );
    event.discard();
    assert!(
        Session::new(&mut server)
            .try_next()
            .expect("input exhausted")
            .is_none()
    );
}

#[test]
fn header_pool_reuses_slots() {
    let mut client = Connection::<Response>::try_new().expect("construct the header client");
    for _ in 0..3 {
        client
            .streams()
            .headers()
            .request(POST, Boundary::More)
            .expect("capacity fixture");
    }
    let mut server = Connection::<Plan>::with_config(Config {
        payload_capacity: capacity::Payload::new(capacity::Payload::default().data(), 2)
            .expect("configure two retained header payloads"),
        ..Config::default()
    })
    .expect("construct the bounded header server");

    let _ = server
        .ingress()
        .ingest(client.output().0)
        .expect("buffer headers");
    let mut held = Vec::new();
    while held.len() < 2 {
        let mut event = Session::new(&mut server)
            .try_next()
            .expect("decode headers")
            .expect("request event");
        if let Event::Head {
            head,
            boundary: Boundary::More,
            ..
        } = unsafe { event.get_mut() }
        {
            held.push(unsafe { ptr::read(head) });
            unsafe {
                event.finish::<false>(None);
            }
        } else {
            event.discard();
        }
    }
    assert!(matches!(
        server.ingress().resume(),
        Err(error @ Error::HeaderDecodeFull { used: 2, limit: 2 }) if error.is_pressure()
    ));
    drop(held);
    let event = Session::new(&mut server)
        .try_next()
        .expect("released header capacity")
        .expect("third head");
    assert!(matches!(event.get(), Event::Head { .. }));
    event.discard();
    assert!(
        Session::new(&mut server)
            .try_next()
            .expect("input exhausted")
            .is_none()
    );
}
