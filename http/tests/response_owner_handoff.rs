use o3::buffer::raw::Input;
use dope_core::executor::Build as _;
use dope_test::reclaim::Events;
pub mod common;

use common::response::handoff::{Destination, Tasks};
use dope_core::driver::settings;
use dope_test::alloc::Tracker;
use o3::buffer::{Residency as _, pool, resident, segments, storage};
use sark_http::{
    payload::{fixed, response::Body},
    request,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn projects_request_owner() {
    let mut retired = Events::default();
    ().run(
        settings::Config::for_profile::<Tasks>(),
        (),
        (),
        &mut retired,
        |(), _, core| {
            let ids = Tasks::ids(core.driver_ref());
            let id = ids.try_next().expect("request identity");
            let bytes = storage::Shared::try_copy(b"prefixpongtrailer").expect("request fixture");
            let resident = bytes.resident();
            let body = request::Bytes::from_shared(id, bytes);
            let pointer = body.as_slice()[6..].as_ptr();
            let ((selected, owner), allocs) = Tracker::count(|| {
                let rejected = body.project(6..64).err().expect("range exceeds request");
                let (body, error) = rejected.into_parts();
                assert_eq!((error.start(), error.end(), error.len()), (6, 64, 17));
                assert_eq!(body.as_slice(), b"prefixpongtrailer");
                assert!(body.id() == id);
                let body = body
                    .project(6..10)
                    .ok()
                    .expect("response range fits request");
                <request::Bytes<'_> as Body<'_>>::try_prepare(body)
                    .expect("prepare request projection")
                    .expect("nonempty projection")
            });
            assert_eq!(allocs, 0);
            assert!(selected == id);
            assert_eq!(owner.as_ref(), b"pong");
            assert_eq!(owner.as_ref().as_ptr(), pointer);
            assert_eq!(owner.resident(), resident);
            assert!(<request::Bytes<'_> as Body<'_>>::store::<
                false,
                (),
                Destination,
            >(Some((selected, owner)), (), Some(id),));
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        retired.0.is_empty(),
        "unexpected retired operations: {:?}",
        retired.0
    );
}

#[test]
fn preserves_foreign_id() {
    let mut retired = Events::default();
    ().run(
        settings::Config::for_profile::<Tasks>(),
        (),
        (),
        &mut retired,
        |(), _, core| {
            let ids = Tasks::ids(core.driver_ref());
            let expected = ids.try_next().expect("expected request identity");
            let foreign = ids.try_next().expect("foreign request identity");
            let owner = storage::Shared::try_copy(b"foreign").expect("foreign request fixture");
            let pointer = owner.as_ref().as_ptr();
            let body = request::Bytes::from_shared(foreign, owner);
            let (selected, owner) = <request::Bytes<'_> as Body<'_>>::try_prepare(body)
                .expect("prepare foreign request")
                .expect("nonempty request");
            assert!(selected == foreign && selected != expected);
            assert_eq!(owner.as_ref(), b"foreign");
            assert_eq!(owner.as_ref().as_ptr(), pointer);
            assert!(!<request::Bytes<'_> as Body<'_>>::store::<
                false,
                (),
                Destination,
            >(Some((selected, owner)), (), Some(expected),));
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        retired.0.is_empty(),
        "unexpected retired operations: {:?}",
        retired.0
    );
}

#[test]
fn releases_empty_response() {
    let body = Vec::<u8>::with_capacity(1);
    let measure = Tracker::begin();
    let prepared = <Vec<u8> as Body<'_>>::try_prepare(body).expect("prepare empty body");
    assert_eq!(measure.finish().deallocations, 1);
    assert!(prepared.is_none());
}

#[test]
fn releases_unrelated_head() {
    let pool = pool::Pool::try_new(1, 16).expect("request head pool");
    let mut lease = pool.acquire().expect("unused pool lease");
    lease
        .try_append(b"request-head")
        .expect("head fits lease")
        .commit();
    let head = lease.freeze().into_shared();
    let body = <fixed::Body<'_> as Body<'_>>::try_prepare(fixed::Body::new(b"static"))
        .expect("prepare static response")
        .expect("nonempty response");
    assert!(pool.acquire().is_none());
    drop(head);
    pool.acquire().expect("released head returns its lease");
    assert_eq!(body.as_ref(), b"static");
}

#[test]
fn defers_request_owner() {
    let owner = storage::NonEmpty::<storage::Shared>::try_from(
        storage::NonEmpty::try_new(b"request".as_slice()).expect("nonempty request"),
    )
    .expect("request fixture");
    let pointer = owner.as_ref().as_ptr();
    let mut owner: Option<segments::raw::Data<'_>> =
        Some(segments::raw::Data::from(storage::NonEmpty::<
            storage::Shared<resident::State<'_>>,
        >::from(owner)));
    {
        let prepared = <&mut Option<segments::raw::Data<'_>> as Body<'_>>::try_prepare(&mut owner)
            .expect("prepare borrowed request");
        let prepared = prepared.as_ref().expect("nonempty request");
        assert_eq!(prepared.contiguous(), Some(b"request".as_slice()));
        assert_eq!(prepared.contiguous().map(<[u8]>::as_ptr), Some(pointer));
    }
    assert_eq!(
        owner
            .as_ref()
            .and_then(segments::raw::Data::contiguous)
            .map(<[u8]>::as_ptr),
        Some(pointer),
    );
}

#[test]
fn retains_request_slice() {
    let owner = storage::NonEmpty::<storage::Shared>::try_from(
        storage::NonEmpty::try_new(b"abcdef".as_slice()).expect("nonempty request"),
    )
    .expect("request fixture");
    let pointer = owner.as_ref()[1..].as_ptr();
    let mut owner: segments::raw::Data<'_> = segments::raw::Data::from(storage::NonEmpty::<
        storage::Shared<resident::State<'_>>,
    >::from(owner));
    let input = segments::raw::View::new(&mut owner, 0)
        .expect("first segment")
        .project(1..5)
        .expect("request range");
    let part = <_ as Body<'_>>::try_prepare(input)
        .expect("prepare request range")
        .expect("nonempty range");
    let body = segments::raw::Data::from(part);
    assert_eq!(body.contiguous(), Some(b"bcde".as_slice()));
    assert_eq!(body.contiguous().map(<[u8]>::as_ptr), Some(pointer));
}

#[test]
fn retains_head_offsets() {
    let owner =
        storage::Shared::try_copy(b"GET /items HTTP/1.1\r\n\r\n").expect("request head fixture");
    let pointer = owner.as_ref()[4..10].as_ptr();
    let mut owner = storage::Shared::<resident::State<'_>>::from(owner);
    let (body, allocs) = Tracker::count(|| {
        let input = Input::from(&mut owner)
            .project(0, 4..10)
            .expect("head range");
        <_ as Body<'_>>::try_prepare(input)
            .expect("prepare head range")
            .expect("nonempty head")
    });
    assert_eq!(allocs, 0);
    drop(owner);
    assert_eq!(body.as_ref(), b"/items");
    assert_eq!(body.as_ref().as_ptr(), pointer);
}

#[test]
fn copies_foreign_borrow() {
    let foreign = Vec::from(&b"foreign"[..]);
    let pointer = foreign.as_ptr();
    let body = <&[u8] as Body<'_>>::try_prepare(foreign.as_slice())
        .expect("prepare foreign borrow")
        .expect("nonempty borrow");
    assert_eq!(body.as_ref(), b"foreign");
    assert_ne!(body.as_ref().as_ptr(), pointer);
}

#[test]
fn keeps_response_segments() {
    let first = storage::NonEmpty::<storage::Shared>::try_from(
        storage::NonEmpty::try_new(b"abc".as_slice()).expect("nonempty first response segment"),
    )
    .expect("first response segment");
    let second = storage::NonEmpty::<storage::Shared>::try_from(
        storage::NonEmpty::try_new(b"def".as_slice()).expect("nonempty second response segment"),
    )
    .expect("second response segment");
    let pointers = [first.as_ref().as_ptr(), second.as_ref().as_ptr()];
    let mut response: Option<segments::raw::Data<'_>> =
        Some(segments::raw::Data::from(storage::NonEmpty::<
            storage::Shared<resident::State<'_>>,
        >::from(first)));
    segments::raw::Data::try_extend(
        &mut response,
        segments::raw::Data::from(
            storage::NonEmpty::<storage::Shared<resident::State<'_>>>::from(second),
        ),
    )
    .expect("response segment assembly");
    let body =
        <segments::raw::Data<'_> as Body<'_>>::try_prepare(response.expect("nonempty response"))
            .expect("prepare response segments");
    assert_eq!(body.count().get(), 2);
    assert!((&body).into_iter().map(|part| part.as_ptr()).eq(pointers));
}

#[test]
fn keeps_request_segments() {
    let first = storage::NonEmpty::<storage::Shared>::try_from(
        storage::NonEmpty::try_new(b"abc".as_slice()).expect("nonempty first request segment"),
    )
    .expect("first request segment");
    let second = storage::NonEmpty::<storage::Shared>::try_from(
        storage::NonEmpty::try_new(b"def".as_slice()).expect("nonempty second request segment"),
    )
    .expect("second request segment");
    let pointers = [first.as_ref().as_ptr(), second.as_ref().as_ptr()];
    let mut request: Option<segments::raw::Data<'_>> =
        Some(segments::raw::Data::from(storage::NonEmpty::<
            storage::Shared<resident::State<'_>>,
        >::from(first)));
    segments::raw::Data::try_extend(
        &mut request,
        segments::raw::Data::from(
            storage::NonEmpty::<storage::Shared<resident::State<'_>>>::from(second),
        ),
    )
    .expect("request segment assembly");
    {
        let prepared =
            <&mut Option<segments::raw::Data<'_>> as Body<'_>>::try_prepare(&mut request)
                .expect("prepare borrowed request");
        let prepared = prepared.as_ref().expect("nonempty request");
        assert_eq!(prepared.count().get(), 2);
        assert!(prepared.into_iter().map(|part| part.as_ptr()).eq(pointers));
    }
    let request = request.as_ref().expect("request owner remains");
    assert_eq!(request.count().get(), 2);
    assert!(request.into_iter().map(|part| part.as_ptr()).eq(pointers));
}
