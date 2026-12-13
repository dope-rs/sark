use dope_quic::stream::send::Buffer;
use std::{convert::Infallible, iter};

use dope_quic::errors::Code;
use sark_http::literal;

use crate::common::{atomic::Setup, field::entry};

pub mod common;

use dope_quic::wire::stream::Id;
use o3::buffer::hold::evidence::On;
use o3::buffer::{resident, segments, storage};
use o3::mem::slot;
use sark_core::{manifold::stream::Boundary, route::fault::Full};
use sark_h3::conn::{
    Error, Refusal,
    io::{Receive, Send, replies},
    output::Content,
};
use std::mem::MaybeUninit;

#[test]
fn rejects_partial_batch() {
    let mut conn = Setup::new(3, 2, usize::MAX)
        .try_build()
        .expect("egress configuration");
    let mut draft = MaybeUninit::uninit();
    let prepared = conn
        .reply()
        .prepare(
            Id::ZERO,
            [literal!(entry(b":status", b"200"))],
            slot::Vacant::new(&mut draft),
        )
        .map(slot::Occupied::into_inner)
        .expect("response head encodes");

    assert!(matches!(
        replies::Data::try_new(Buffer::Owned(b"body".to_vec()))
            .map(|body| prepared.commit::<On>(Some(body), Boundary::End)),
        Ok(Err(Refusal::Fatal(Error::BudgetWire(Full {
            used: 0,
            added: 11,
            limit: 2,
        })))),
    ));
    assert!(conn.events().poll_write().expect("write queue").is_none());
}

#[test]
fn keeps_rejected_owner() {
    let mut conn = Setup::new(2, usize::MAX, usize::MAX)
        .try_build()
        .expect("egress configuration");
    let mut draft = MaybeUninit::uninit();
    let prepared = conn
        .reply()
        .prepare(
            Id::ZERO,
            [literal!(entry(b":status", b"204"))],
            slot::Vacant::new(&mut draft),
        )
        .map(slot::Occupied::into_inner)
        .expect("response head encodes");
    let body = Vec::with_capacity(32);
    let pointer = body.as_ptr();

    let (error, body) = replies::Data::try_new(Buffer::Owned(body))
        .err()
        .expect("empty DATA is rejected with its draft");
    assert!(
        matches!(&body, Buffer::Owned(_)),
        "rejected draft retains its owned body"
    );
    if let Buffer::Owned(body) = body {
        assert_eq!(error, replies::Error::Empty);
        assert_eq!(body.as_ptr(), pointer);
        prepared
            .commit::<On>(None, Boundary::End)
            .expect("recovered head must finish");
        assert!(matches!(
            conn.events()
                .poll_write()
                .expect("write queue")
                .expect("queued write")
                .boundary(),
            Boundary::End
        ));
        assert!(conn.events().poll_write().expect("write queue").is_none());
    }
}

#[test]
fn wire_precedes_resident() {
    let mut conn = Setup::new(2, 2, 2).try_build().expect("egress limits");
    assert!(matches!(
        conn.reply().send(Id::ZERO, b"abc".to_vec(), Boundary::End),
        Err((Refusal::Fatal(Error::BudgetWire(Full {
            used: 0,
            added: 5,
            limit: 2,
        })), body)) if body == b"abc"
    ));
}

#[test]
fn releases_wire_credit() {
    let stream = Id::ZERO;
    let mut conn = Setup::new(8, 6, usize::MAX)
        .try_build()
        .expect("egress configuration");

    Send::new(&mut conn)
        .owned(stream, b"abc".to_vec(), Boundary::More)
        .expect("first write fits wire budget");
    assert!(
        (Send::new(&mut conn).owned(stream, b"abc".to_vec(), Boundary::More))
            == (Err(Error::BudgetWire(Full {
                used: 5,
                added: 5,
                limit: 6,
            })))
    );
    {
        let released = conn
            .events()
            .poll_write()
            .expect("write queue")
            .expect("queued write");
        assert!((released.stream_id()) == (stream));
    }
    Send::new(&mut conn)
        .owned(stream, b"abc".to_vec(), Boundary::More)
        .expect("handoff releases wire charge");
}

#[test]
fn tracks_resident_owner() {
    let stream = Id::ZERO;
    let mut conn = Setup::new(8, 6, 64)
        .try_build()
        .expect("egress configuration");
    let owner = || {
        let mut backing = Vec::with_capacity(48);
        backing.push(0x5a);
        storage::Shared::try_from(&mut backing)
    };

    let first = (owner()).expect("first resident owner must allocate");
    assert!(
        Send::new(&mut conn)
            .shared(stream, first, Boundary::More)
            .is_ok(),
        "first owner fits resident budget"
    );
    let second = (owner()).expect("second resident owner must allocate");
    assert!(
        (Send::new(&mut conn).shared(stream, second, Boundary::More))
            == (Err(Error::BudgetResident(Full {
                used: 48,
                added: 48,
                limit: 64,
            }))),
        "two tiny slices must not hide ninety-six resident bytes"
    );
    {
        let released = conn
            .events()
            .poll_write()
            .expect("write queue")
            .expect("queued write");
        assert!((released.stream_id()) == (stream));
    }
    let retry = (owner()).expect("retried resident owner must allocate");
    assert!(
        Send::new(&mut conn)
            .shared(stream, retry, Boundary::More)
            .is_ok(),
        "handoff releases owner charge"
    );
}

#[test]
fn keeps_body_on_pressure() {
    const BODY: [u8; 32] = [0x62; 32];

    let stream = Id::ZERO;
    for critical in [false, true] {
        let mut conn = Setup::new(2, usize::MAX, usize::MAX)
            .try_build()
            .expect("egress configuration");
        if critical {
            let busy = Id::new(3).expect("critical stream");
            conn.control()
                .open(busy)
                .expect("control prefix enters queue");
            conn.control()
                .open_encoder(Id::new(7).expect("encoder stream"))
                .expect("critical writes fill queue");
        } else {
            Send::new(&mut conn)
                .data(stream, b"busy", Boundary::More)
                .expect("regular write fills queue");
        }
        let body = segments::raw::Data::<'_, (), Infallible>::new(storage::Shared::<
            resident::State<'_>,
        >::from(BODY.as_slice()))
        .expect("nonempty body");
        let pointer = body.front().as_ptr();

        let Err((Refusal::Pressure(error), body)) = conn.reply().send(stream, body, Boundary::End)
        else {
            unreachable!("pressure");
        };
        if critical {
            assert!(matches!(
                error,
                Error::Egress(o3::depot::queue::group::Error::Entries(shortage))
                    if shortage.requested.get() == 1 && shortage.available == 0
            ));
        } else {
            assert_eq!(
                error,
                Error::QueueRegular(Full {
                    used: 1,
                    added: 1,
                    limit: 1,
                })
            );
        }
        assert_eq!(body.front().as_ptr(), pointer);
        for expected in if critical { &[3, 7][..] } else { &[0][..] } {
            let released = conn
                .events()
                .poll_write()
                .expect("write queue")
                .expect("queued write");
            assert_eq!(released.stream_id().get(), *expected);
        }
        assert!(
            conn.reply().send(stream, body, Boundary::End).is_ok(),
            "returned body must remain sendable",
        );
        let write = conn
            .events()
            .poll_write()
            .expect("write queue")
            .expect("queued write");
        assert!(
            matches!(
                write.content,
                Content::Data { payload: Some(Buffer::Retained(body)), .. }
                    if body.front().as_ptr() == pointer
            ),
            "retry preserves the single physical owner"
        );
    }
}

#[test]
fn static_owner_is_free() {
    const BODY: [u8; 256] = [0x73; 256];

    let stream = Id::ZERO;
    let mut conn = Setup::new(2, 1024, 2)
        .try_build()
        .expect("egress configuration");
    let body = segments::raw::Data::<'_, (), Infallible>::new(
        storage::Shared::<resident::State<'_>>::from(BODY.as_slice()),
    )
    .expect("nonempty body");
    assert!(
        conn.reply().send(stream, body, Boundary::More).is_ok(),
        "static owner fits write budget",
    );

    assert!(conn.wire_len() > BODY.len());
    assert_eq!(conn.resident_len(), 0);
    assert!(conn.retained(stream).expect("retained charge").is_empty());
    let write = conn
        .events()
        .poll_write()
        .expect("write queue")
        .expect("queued write");
    assert!(
        matches!(
            write.content,
            Content::Data { payload: Some(Buffer::Retained(body)), .. }
                if body.contiguous() == Some(BODY.as_slice())
        ),
        "static DATA preserves its retained owner"
    );
}

#[test]
fn stop_releases_target() {
    let first = Id::ZERO;
    let second = Id::new(4).expect("stream id");
    let mut conn = Setup::new(5, usize::MAX, usize::MAX)
        .try_build()
        .expect("egress configuration");
    let mut draft = MaybeUninit::uninit();
    let first_tx = conn
        .reply()
        .prepare(
            first,
            [literal!(entry(b":status", b"200"))],
            slot::Vacant::new(&mut draft),
        )
        .map(slot::Occupied::into_inner)
        .expect("first fixture response head must encode");
    let done =
        replies::Data::try_new(Buffer::Owned(b"first".to_vec())).map(|body| (first_tx, body));
    assert!(done.is_ok(), "fixture body fits one DATA frame");
    if let Ok((prepared, body)) = done {
        let [first_q] = prepared
            .commit::<On>(Some(body), Boundary::End)
            .expect("first prepared response commits");
        let mut next = MaybeUninit::uninit();
        let next_tx = conn
            .reply()
            .prepare(
                second,
                [literal!(entry(b":status", b"200"))],
                slot::Vacant::new(&mut next),
            )
            .map(slot::Occupied::into_inner)
            .expect("second fixture response head must encode");
        let done =
            replies::Data::try_new(Buffer::Owned(b"second".to_vec())).map(|body| (next_tx, body));
        assert!(done.is_ok(), "fixture body fits one DATA frame");
        if let Ok((prepared, body)) = done {
            let [second_q] = prepared
                .commit::<On>(Some(body), Boundary::End)
                .expect("second prepared response commits");

            assert!(
                matches!(
                    Receive::new(&mut conn).stop(first, None, Code::from_u16(0x10)),
                    Ok(released) if released == first_q
                ),
                "peer stop must release the exact target charge"
            );
            assert!(conn.retained(second).expect("retained charge") == second_q);
            let writes: Vec<_> =
                iter::from_fn(|| conn.events().poll_write().expect("write queue")).collect();
            assert_eq!(writes.len(), 2);
            assert!(writes.iter().all(|write| write.stream_id() == second));
        }
    }
}
