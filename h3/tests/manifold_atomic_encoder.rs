use common::atomic::{Setup, content::{Echo, Head, retained}};
use dope_quic::wire::stream::Id;
use o3::buffer::{hold, pool::Pool, resident, segments::{self, Shape}, storage};
use sark_core::{
    body::admit::{Length, Plan, Retention},
    decode::dispatch::Destination as _,
    request,
};
use sark_h3::{
    conn::{Connection, Error, output::WritePayload},
    manifold::encoder::Encoder,
    stream::Target,
};
use sark_http::{
    field::{Value, metadata::section::storage::Bytes},
    payload::response::{Method, dispatch::Transaction as _, headers, status::Code},
};

pub mod common;

fn inspect(conn: &mut Connection<'_>, expected: &[u8], pointer: *const u8) -> Result<(), Error> {
    loop {
        let write = conn.events().poll_write()?.expect("committed response DATA");
        let Some(body) = write.payload else { continue; };
        assert!(matches!(&body, WritePayload::Shared(_) | WritePayload::Retained(_)));
        let bytes = match &body {
            WritePayload::Shared(owner) => owner.as_ref(),
            WritePayload::Retained(owner) => owner.as_slice(),
            WritePayload::Owned(_) | WritePayload::Segmented(_) => &[],
        };
        assert_eq!(bytes, expected);
        assert_eq!(bytes.as_ptr(), pointer);
        return Ok(());
    }
}

#[test]
fn charges_retained_headers() -> Result<(), Error> {
    let mut conn = Setup::with_writes(2).try_build::<'static>().expect("H3 queue");
    let headers = [headers::Entry::new(
        headers::Name::try_bytes(b"x-long").expect("header name"),
        Value::try_bytes(&[b'a'; 64]).expect("header value"),
    )];
    let charge = Encoder::new(&mut conn, Target::new(Id::ZERO), Method::Other)
        .ready(None)
        .fixed(Code::OK, headers, Vec::new())?
        .finish();
    let retained = conn.retained(Id::ZERO)?;
    assert_eq!(retained.owners, 1);
    assert_eq!(charge, retained);
    Ok(())
}

#[test]
fn rejects_partial_response() {
    let mut conn = Setup::with_writes(2).try_build::<'static>().expect("H3 queue");
    let result = Encoder::new(&mut conn, Target::new(Id::ZERO), Method::Other)
        .ready(None)
        .fixed(Code::OK, (), b"body".to_vec());
    assert!(matches!(
        result,
        Err(Error::QueueRegular { queued: 0, additional: 2, limit: 1 })
    ));
    assert!(matches!(conn.events().poll_write(), Ok(None)));
}

#[test]
fn moves_request_provenance() -> Result<(), Error> {
    let mut conn = Setup::with_writes(3).try_build::<'static>().expect("H3 queue");
    let request = storage::Shared::try_copy(b"request-owner").expect("owner");
    let pointer = request.as_ref().as_ptr();
    let request = Shape::from(resident::Shared::from(request));
    let expected = hold::Charge::from(&request);
    let charge = Encoder::new(&mut conn, Target::new(Id::ZERO), Method::Other)
        .dispatch::<Echo, bool>((), retained(request), &true)
        .expect("borrowed segment response");
    assert_eq!(charge, expected);
    inspect(&mut conn, b"request-owner", pointer)?;
    Ok(())
}

#[test]
fn commits_request_lineage() -> Result<(), Error> {
    let mut conn = Setup::with_writes(3).try_build::<'static>().expect("H3 queue");
    let request = storage::Shared::try_copy(b"same-owner").expect("owner");
    let pointer = request.as_ref().as_ptr();
    let request = Shape::from(resident::Shared::from(request));
    let expected = hold::Charge::from(&request);
    let charge = Encoder::new(&mut conn, Target::new(Id::ZERO), Method::Other)
        .dispatch::<Echo, bool>((), retained(request), &false)
        .expect("whole request response");
    assert_eq!(charge, expected);
    inspect(&mut conn, b"same-owner", pointer)?;
    Ok(())
}

#[test]
fn sums_linked_segments() -> Result<(), Error> {
    let mut conn = Setup::with_writes(3).try_build::<'static>().expect("H3 queue");
    let mut request = segments::Pool::try_new(segments::Plan { segments: 2, chains: 1 })
        .expect("segment metadata")
        .into_chain();
    let first = storage::Shared::try_copy(b"first").expect("first owner");
    let second = storage::Shared::try_copy(b"second").expect("second owner");
    request.try_push(resident::Shared::from(first)).expect("first segment");
    request.try_push(resident::Shared::from(second)).expect("second segment");
    let request = request.into_shape();
    let expected = hold::Charge::from(&request);
    let charge = Encoder::new(&mut conn, Target::new(Id::ZERO), Method::Other)
        .dispatch::<Echo, bool>((), retained(request), &false)
        .expect("whole segmented response");
    assert_eq!(charge, expected);
    assert_eq!(conn.retained(Id::ZERO)?, expected);
    Ok(())
}

#[test]
fn drops_rejected_lineage() {
    let mut conn = Setup::with_writes(2).try_build::<'static>().expect("H3 queue");
    let pool = Pool::try_new(1, 32).expect("request pool");
    let mut lease = pool.acquire().expect("request slot");
    lease.try_append(b"same-owner").expect("body fits").commit();
    let request: storage::Shared = Bytes::new(lease.freeze()).into();
    let request = Shape::from(resident::Shared::from(request));
    let result = Encoder::new(&mut conn, Target::new(Id::ZERO), Method::Other)
        .dispatch::<Echo, bool>((), retained(request), &false);
    assert!(matches!(
        result,
        Err(Err(Error::QueueRegular { queued: 0, additional: 2, limit: 1 }))
    ));
    assert!(matches!(conn.events().poll_write(), Ok(None)));
    assert!(pool.acquire().is_some(), "rejected original owner is released");
}

#[test]
fn keeps_head_zero_copy() -> Result<(), Error> {
    let mut conn = Setup::with_writes(3).try_build::<'static>().expect("H3 queue");
    let pool = Pool::try_new(1, 64).expect("head pool");
    let mut lease = pool.acquire().expect("head slot");
    lease.try_append(b"head-owner").expect("head fits").commit();
    let head = Bytes::new(lease.freeze());
    let pointer = head.as_bytes().as_ptr();
    let len = head.as_bytes().len();
    let head = request::Head::<_>::from_path(head, 0..len, len, None).expect("head range");
    // This schema has no path or header fields; its raw owner is unchanged.
    let head = unsafe { request::raw::Parsed::<_, Head>::new(head, (), ()) };
    let body = Plan::new(Retention::Discarded, 0, Length::Known(0))
        .try_finish(0, 0, ())
        .expect("empty body");
    Encoder::new(&mut conn, Target::new(Id::ZERO), Method::Other)
        .dispatch::<Head, ()>(head, body, &())
        .expect("head response");
    assert!(pool.acquire().is_none());
    inspect(&mut conn, b"head-owner", pointer)?;
    assert!(pool.acquire().is_some());
    Ok(())
}

#[test]
fn copies_foreign_body() -> Result<(), Error> {
    let mut conn = Setup::with_writes(3).try_build::<'static>().expect("H3 queue");
    let foreign = &b"foreign"[..];
    let charge = Encoder::new(&mut conn, Target::new(Id::ZERO), Method::Other)
        .ready(None)
        .fixed(Code::OK, (), foreign)?
        .finish();
    assert_eq!(charge.owners, 1);
    loop {
        let write = conn.events().poll_write()?.expect("response DATA");
        let Some(body) = write.payload else { continue; };
        assert!(matches!(&body, WritePayload::Shared(_)), "copied body");
        if let WritePayload::Shared(owner) = body {
            assert_eq!(owner.as_ref(), foreign);
            assert_ne!(owner.as_ref().as_ptr(), foreign.as_ptr());
        }
        break;
    }
    Ok(())
}
