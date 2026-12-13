use std::{cell::Cell, num::NonZero, ops::ControlFlow};

use sark_h2::conn::{
    config::capacity,
    event::{Event, Retirement},
};

use o3::{
    base::cell::region,
    buffer::{hold, pool::Pool, resident, storage},
};
use sark_core::http::{
    field::metadata::{
        block::{Plan, Response},
        map::record::Entry,
        section::rules,
    },
    preface::CLIENT,
};
use sark_core::{manifold::stream::Boundary, route::fault::Full};
use sark_h2::{
    conn::{
        Error,
        config::{Config, Validated},
        machine::Connection,
    },
    frame::numbers::ErrorCode,
    hpack::encode::Encoder,
};

use crate::common::{
    Counted,
    capacity::{Fragments, POST, Upload},
    protocol::{Session, session::Frame},
    retain::Frames,
};

#[test]
fn retain_scope() {
    use o3::{buffer::segments, mem::rc};
    use sark_core::{
        body::flow::Failure,
        manifold::client::event::{Classify, Error::Unavailable},
    };

    let cause = segments::Error::Retain(rc::Error::Exhausted);
    let input = Error::from(cause);
    assert_eq!(input.kind(), Unavailable);
    assert_eq!(input.code(), ErrorCode::InternalError);
    assert!(!input.is_pressure());
    let join = segments::raw::JoinError::from(cause);
    assert_eq!(
        ErrorCode::CODES.reject(join.reject()),
        ErrorCode::EnhanceYourCalm
    );
}

#[test]
fn resident_append() {
    let mut domain = resident::Domain::new();
    region::Seed::scope(&mut domain, |seed, domain| {
        let budget = domain
            .try_budget(CLIENT.len(), seed)
            .expect("preface budget");
        let plan = Validated::new(Config::default()).expect("server config");
        let mut server: Connection<
            Plan,
            rules::RetainRaw,
            storage::Shared<resident::State<'_>>,
            rules::RejectPush,
            Retirement,
            (),
        > = plan.open().expect("server");
        let _ = server.ingress().ingest(&[]).expect("empty unbound resume");
        let Err(error) = server.ingress().ingest(&CLIENT[..4]) else {
            panic!("unbound copy")
        };
        assert_eq!(error, Error::Authority(resident::BindError::Unbound));
        assert!(!error.is_pressure());
        let mut used = 1;
        let Err(error) = server.ingress().borrow_scope(&CLIENT, &mut used) else {
            panic!("unbound scoped input")
        };
        assert_eq!(error, Error::Authority(resident::BindError::Unbound));
        assert_eq!(used, 0);
        server.ingress().bind(budget);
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
        let Err(error) = server.ingress().ingest(&[0; 25]) else {
            panic!("append budget")
        };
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
    region::Seed::scope(&mut domain, |seed, domain| {
        let budget = domain
            .try_budget(16_384 + 512, seed)
            .expect("copy headroom");
        let mut client = Connection::<Response>::try_new().expect("client");
        let stream = client
            .egress()
            .request(POST, Boundary::More)
            .expect("request");
        let plan = Validated::new(Config::default()).expect("server config");
        let mut server: Connection<Plan, rules::RetainRaw, storage::Shared<resident::State<'_>>> =
            plan.open().expect("server").bound(budget);
        let _ = server
            .ingress()
            .ingest(client.protocol().output().0)
            .expect("request head");
        Session::new(&mut server).try_drain().expect("drain input");
        let blocker =
            resident::Exact::try_slices(budget.any(), [&[0; 512]]).expect("transient owner");
        let input = resident::Exact::try_slices(budget.any(), [&stream.record(None)])
            .expect("input owner")
            .into_shared();
        let Err(error) = server.ingress().ingest(input) else {
            panic!("copy budget is occupied")
        };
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
        let Some(Event::Data {
            data,
            boundary: Boundary::More,
            ..
        }) = Session::new(&mut server).try_event().expect("decode DATA")
        else {
            panic!("one committed DATA frame")
        };
        Session::new(&mut server)
            .try_drain()
            .expect("discard record extension");
        assert!(data.chunks().flatten().eq([b'x'; 512].as_slice()));
        assert!(server.next_event().is_none());
        assert_eq!(budget.resident(), 512);
        drop(data);
        assert_eq!(budget.resident(), 0);
    });
}

#[test]
fn scoped_copy_retries() {
    let mut domain = resident::Domain::new();
    region::Seed::scope(&mut domain, |seed, domain| {
        let budget = domain.try_budget(8, seed).expect("final DATA budget");
        let mut client = Connection::<Response>::try_new().expect("client");
        let stream = client
            .egress()
            .request(POST, Boundary::More)
            .expect("request");
        let plan = Validated::new(Config {
            payload_capacity: capacity::Payload::new(1, 1).expect("one payload permit"),
            ..Config::default()
        })
        .expect("server config");
        let mut server: Connection<Plan, rules::RetainRaw, storage::Shared<resident::State<'_>>> =
            plan.open().expect("server").bound(budget);
        let _ = server
            .ingress()
            .ingest(storage::Shared::<resident::State<'_>>::from(
                storage::Shared::try_copy(client.protocol().output().0).expect("request owner"),
            ))
            .expect("request head");
        Session::new(&mut server).try_drain().expect("drain input");
        server.consume(usize::MAX);

        let record = stream.record(None);
        let payload = &record[9..17];
        let wire = Frame::new(stream.into_u32(), payload)
            .try_data(Boundary::End)
            .expect("final DATA");
        let pool = Pool::try_new(1, 16_384).expect("receive owner");
        let owner = pool
            .try_copy_mut(&wire)
            .expect("DATA fits owner")
            .expect("receive owner is vacant")
            .freeze()
            .into_shared();
        let nonfinal = stream.data(1);
        let _ = server
            .ingress()
            .ingest(storage::Shared::<resident::State<'_>>::from(
                storage::Shared::try_copy(&nonfinal).expect("nonfinal owner"),
            ))
            .expect("nonfinal DATA");
        let Some(Event::Data {
            data: first,
            boundary: Boundary::More,
            ..
        }) = Session::new(&mut server)
            .try_event()
            .expect("decode nonfinal DATA")
        else {
            panic!("nonfinal DATA event")
        };
        let reads = Cell::new(0);
        let counted = Counted {
            bytes: &nonfinal,
            reads: &reads,
        };
        let held = budget.resident();
        let mut used = 0;
        let Err(error) = server.ingress().borrow_scope(&counted, &mut used) else {
            panic!("the held permit refuses the next scoped DATA")
        };
        assert_eq!(error, Error::PayloadFull(Full::slots(1)));
        assert_eq!(error.code(), ErrorCode::EnhanceYourCalm);
        assert_eq!(used, 0);
        assert_eq!(reads.get(), 0);
        assert_eq!(budget.resident(), held);
        assert!(server.next_event().is_none());
        drop(first);
        let _ = server
            .ingress()
            .borrow_scope(&counted, &mut used)
            .expect("retry after the permit releases");
        assert_eq!(used, nonfinal.len());
        assert_eq!(reads.get(), 1);
        let Some(Event::Data {
            data: second,
            boundary: Boundary::More,
            ..
        }) = Session::new(&mut server)
            .try_event()
            .expect("decode scoped DATA")
        else {
            panic!("scoped DATA event")
        };
        assert!(second.chunks().flatten().eq(b"abcde"));
        drop(second);
        assert_eq!(budget.resident(), 0);
        let blocker =
            resident::Exact::try_slices(budget.any(), [payload]).expect("occupied budget");
        let active = server.state().streams().get(stream);
        let before = (
            server.state().flow().recv_window().value(),
            active
                .map(|(_, value)| value.recv_window())
                .expect("stream window")
                .value(),
            active.map(|(_, value)| value.state()),
        );
        let mut consumed = 0;
        let Err(error) = server.ingress().borrow_scope(&owner, &mut consumed) else {
            panic!("final copy exceeds occupied budget")
        };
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
        let active = server.state().streams().get(stream);
        assert_eq!(
            (
                server.state().flow().recv_window().value(),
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

        let _ = server
            .ingress()
            .borrow_scope(&owner, &mut consumed)
            .expect("retry with the same source and restored reservations");
        assert_eq!(consumed, wire.len());
        drop(owner);
        assert_eq!(pool.available(), 1);
        let Some(Event::Data {
            data,
            boundary: Boundary::End,
            ..
        }) = Session::new(&mut server).try_event().expect("decode DATA")
        else {
            panic!("one committed final DATA event")
        };
        assert!(data.chunks().flatten().eq(payload));
        assert!(server.next_event().is_none());
        assert_eq!(server.state().flow().recv_window().value(), before.0 - 8);
        assert_eq!(
            server
                .state()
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
                .ingest(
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
        .egress()
        .request(POST, Boundary::More)
        .expect("capacity fixture");
    assert!(matches!(
        client.egress().try_send(id, b"one", Boundary::More),
        Ok(ControlFlow::Continue(3))
    ));
    assert!(matches!(
        client.egress().try_send(id, b"two", Boundary::End),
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
        .ingest(client.protocol().output().0)
        .expect("buffer upload");
    let (key, first) = loop {
        if let Event::Data {
            stream_id: sid,
            data,
            boundary: Boundary::More,
        } = Session::new(&mut server)
            .try_event()
            .expect("decode upload")
            .expect("upload event")
        {
            break (sid, data);
        }
    };
    let credit = |server: &Connection<'_, Plan>| {
        let state = server.state();
        let stream = state.streams().record_at(key).expect("active upload");
        (
            state.flow().recv_window().value(),
            stream.recv_window().value(),
            server.protocol().queued(),
        )
    };
    let (conn, stream, queued) = credit(&server);
    let error = server.ingress().resume();
    assert!(
        error.as_ref().is_err_and(|error| {
            matches!(
                error,
                Error::PayloadFull(Full {
                    used: 1,
                    added: (),
                    limit: 1
                })
            ) && error.code() == ErrorCode::EnhanceYourCalm
        }),
        "{error:?}"
    );
    assert_eq!(credit(&server), (conn, stream, queued));
    assert!(!server.has_event());
    assert!(first.chunks().flatten().eq(b"one".iter()));
    drop(first);
    assert!(matches!(
        Session::new(&mut server).try_event().expect("retry DATA"),
        Some(Event::Data { stream_id: sid, data, boundary: Boundary::End })
            if sid == key && data.chunks().flatten().eq(b"two".iter())
    ));
    assert_eq!(credit(&server), (conn - 3, stream - 3, queued));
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
            .egress()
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
        .ingest(client.protocol().output().0)
        .expect("buffer headers");
    let mut held = Vec::new();
    while held.len() < 2 {
        if let Event::Head {
            head,
            boundary: Boundary::More,
            ..
        } = Session::new(&mut server)
            .try_event()
            .expect("decode headers")
            .expect("request event")
        {
            held.push(head);
        }
    }
    assert!(matches!(
        server.ingress().resume(),
        Err(error @ Error::HeaderDecodeFull(Full {
            used: 2,
            added: (),
            limit: 2,
        })) if error.is_pressure()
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
