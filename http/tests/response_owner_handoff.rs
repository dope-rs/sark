pub mod common;

use std::convert::Infallible;

use common::response::handoff::Tasks;
use dope_core::driver::{ settings};
use dope_test::{
    alloc::Tracker,
    scope::{Driver, Error},
};
use o3::buffer::{
    Residency as _, bytes::scope, hold, pool, resident,
    segments::{self, Shape},
    storage,
};
use sark_http::{
    owner::handoff,
    payload::{fixed, response::Body as _},
    request::{
        self,
        body::{Ref, Retained},
    },
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn projects_request_owner() {
    ids(|ids| {
        let id = ids.try_next().expect("request identity");
        let bytes = storage::Shared::try_copy(b"prefixpongtrailer").expect("request fixture");
        let resident = bytes.resident();
        let body = request::Bytes::from_shared(id, bytes);
        let expected = body.as_slice()[6..].as_ptr();
        let ((selected, charge), allocs) = Tracker::count(|| {
            let rejected = body.project(6..64).err().expect("range exceeds request");
            let (body, error) = rejected.into_parts();
            assert_eq!((error.start(), error.end(), error.len()), (6, 64, 17));
            assert_eq!(body.as_slice(), b"prefixpongtrailer");
            assert!(body.id() == id);
            let body = body.project(6..10).ok().expect("response range fits request");
            assert_eq!(body.as_slice(), b"pong");
            assert_eq!(body.as_slice().as_ptr(), expected);
            assert!(body.id() == id);
            let selected = body.try_resolve(&handoff::Slot::task(id))
                .expect("request projection resolves");
            let charge = match &selected {
                handoff::Selection::Linked(body) => Some(Retained::Segments(body).charge()),
                _ => None,
            }.expect("request projection stays linked");
            (selected, charge)
        });
        assert_eq!(allocs, 0);
        assert!(matches!(selected, handoff::Selection::Linked(_)));
        assert!(charge == hold::Charge::from_owner(4, resident));
    });
}

#[test]
fn segments_foreign_request() {
    ids(|ids| {
        let expected = ids.try_next().expect("expected request identity");
        let foreign = ids.try_next().expect("foreign request identity");
        let body = storage::Shared::try_copy(b"foreign")
            .expect("the foreign request fixture must allocate");
        let body = request::Segments::new(foreign, Shape::from(resident::Shared::from(body)));
        let slot = handoff::Slot::task(expected);
        let selected = body.try_resolve(&slot).expect("the response body must resolve");
        let body = match selected {
            handoff::Selection::Segmented(body) => Some(body),
            _ => None,
        }.expect("a foreign request remains independent");
        assert!(slot.linked_segments(&body).expect("linked charge") == hold::Charge::default());
    });
}

#[test]
fn releases_empty_response_at_selection() {
    let body = Vec::<u8>::with_capacity(1);
    let measurement = Tracker::begin();
    let selected = body.try_resolve(&handoff::Slot::empty()).expect("select empty body");
    assert_eq!(measurement.finish().deallocations, 1);
    let selected: handoff::Selection<'_, Infallible, Infallible> = selected.into();
    assert!(matches!(selected, handoff::Selection::Empty));
}

#[test]
fn releases_unrelated_head() {
    let pool = pool::Pool::try_new(1, 16).expect("the request head pool must allocate");
    let mut lease = pool.acquire().expect("the unused pool must provide its lease");
    let append = lease.try_append(b"request-head").expect("the request head must fit its lease");
    append.commit();
    scope::Owner::with(lease.freeze().into_shared(), |head| {
        let slot = handoff::Slot::empty().with_head(head.view());
        let selected = fixed::Body::new(b"static")
            .try_resolve(&slot).expect("the static response must resolve");
        assert!(pool.acquire().is_none());
        let body = match selected {
            handoff::Selection::Fixed(body) => Some(body),
            _ => None,
        }.expect("the static body must remain fixed");
        drop(head);
        pool.acquire().expect("released head returns its lease");
        assert_eq!(body.as_slice(), b"static");
    });
}

#[test]
fn defers_request_owner() {
    let owner = storage::Shared::try_copy(b"request").expect("the request fixture must allocate");
    let pointer = owner.as_ref().as_ptr();
    let owner = Shape::from(resident::Shared::from(owner));
    {
        let view = Ref::from(&owner);
        let selected = view.try_resolve(&handoff::Slot::new(view))
            .expect("the response body must resolve");
        assert!(matches!(selected, handoff::Selection::Body(_)));
    }
    let body = owner;
    let bytes = body.contiguous().expect("the original request remains contiguous");
    assert_eq!(bytes, b"request");
    assert_eq!(bytes.as_ptr(), pointer);
}

#[test]
fn retains_request_slice() {
    let owner = storage::Shared::try_copy(b"abcdef").expect("the request fixture must allocate");
    let owner = Shape::from(resident::Shared::from(owner));
    let source = owner.contiguous().expect("the single request segment must be contiguous");
    let slice = &source[1..5];
    let slot = handoff::Slot::new(Ref::from(&owner));
    let selected = slice.try_resolve(&slot).expect("the response body must resolve");
    let retained = match selected {
        handoff::Selection::Linked(retained) => Some(retained),
        _ => None,
    }.expect("the request slice must stay linked");
    let bytes = retained.contiguous().expect("the retained request slice must stay contiguous");
    assert_eq!(bytes, b"bcde");
    assert_eq!(bytes.as_ptr(), slice.as_ptr());
}

#[test]
fn retains_head_offsets() {
    let owner = storage::Shared::try_copy(b"GET /items HTTP/1.1\r\n\r\n")
        .expect("the request head fixture must allocate");
    let pointer = owner.as_ref()[4..10].as_ptr();
    let (body, allocs) = Tracker::count(|| {
        scope::Owner::with(owner, |head| {
            let slot = handoff::Slot::empty().with_head(head.view());
            let selected = head.as_ref()[4..10].try_resolve(&slot)
                .expect("the selected head must resolve without a copy");
            let range = match selected {
                handoff::Selection::Head(range) => Some(range),
                _ => None,
            }.expect("the response selects the original header");
            head.project(range)
        })
    });
    assert_eq!(allocs, 0);
    assert_eq!(body.as_ref(), b"/items");
    assert_eq!(body.as_ref().as_ptr(), pointer);
}

#[test]
fn copies_foreign_borrow() {
    let request = Shape::<resident::Shared<'static>>::Empty;
    let foreign = Vec::from(&b"foreign"[..]);
    let source = foreign.as_ptr();
    let slot = handoff::Slot::new(Ref::from(&request));
    let selected = foreign.as_slice().try_resolve(&slot).expect("the response body must resolve");
    let body = match selected {
        handoff::Selection::Copied(body) => Some(body),
        _ => None,
    }.expect("the foreign borrow must become an owned copy");
    assert_eq!(body.as_ref(), b"foreign");
    assert_ne!(body.as_ref().as_ptr(), source);
}

#[test]
fn keeps_response_segments() {
    let first = storage::Shared::try_copy(b"abc").expect("first response segment");
    let second = storage::Shared::try_copy(b"def").expect("second response segment");
    let pointers = [first.as_ref().as_ptr(), second.as_ref().as_ptr()];
    let mut response = Shape::from(resident::Shared::from(first));
    response.try_append(Shape::from(resident::Shared::from(second)))
        .expect("response segment assembly must succeed");
    let request = Shape::<resident::Shared<'static>>::Empty;
    let slot = handoff::Slot::new(Ref::from(&request));
    let selected = response.try_resolve(&slot).expect("the response body must resolve");
    let retained = match selected {
        handoff::Selection::Segmented(retained) => Some(retained),
        _ => None,
    }.expect("the segmented response must retain its segments");
    assert!(retained.count() == segments::Count::TWO);
    assert!(retained.segments().map(|part| part.as_ptr()).eq(pointers));
}

#[test]
fn keeps_request_segments() {
    let first = storage::Shared::try_copy(b"abc").expect("first request segment");
    let second = storage::Shared::try_copy(b"def").expect("second request segment");
    let pointers = [first.as_ref().as_ptr(), second.as_ref().as_ptr()];
    let mut request = Shape::from(resident::Shared::from(first));
    request.try_append(Shape::from(resident::Shared::from(second)))
        .expect("request segment assembly must succeed");
    {
        let view = Ref::from(&request);
        let slot = handoff::Slot::new(view);
        let selected = view.try_resolve(&slot).expect("the response body must resolve");
        assert!(matches!(selected, handoff::Selection::Body(_)));
    }
    let retained = request;
    assert!(retained.count() == segments::Count::TWO);
    assert!(retained.segments().map(|part| part.as_ptr()).eq(pointers));
}

fn ids(run: impl for<'d> FnOnce(request::Seq<'d>)) {
    let mut reports = Vec::new();
    Driver::new(settings::Config::for_profile::<Tasks>()).with_driver(
        |driver| Tasks::with_ids(driver, run),
        |event| reports.push(event),
        |result| {
            result
                .as_ref()
                .map_err(Error::cause)
                .expect("identity scope lifetime");
        },
    );
    assert!(
        reports.is_empty(),
        "identity-only scope returned I/O: {reports:?}"
    );
}
