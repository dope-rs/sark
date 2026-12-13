pub mod common;

use common::response::handoff::{Destination, Tasks};
use dope_core::driver::settings;
use dope_test::{alloc::Tracker, harness::Executor};
use o3::buffer::{
    Residency as _,
    raw::Input,
    resident,
    segments::raw::{Data, View},
    storage::Shared,
};
use sark_http::{
    payload::response::{Body, dispatch::chunk::Chunk},
    request,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn projects_request_owner() {
    Executor((), settings::Config::for_profile::<Tasks>())
        .try_clean(|core, _: &mut (), _| {
            let ids = Tasks::ids(core.driver_ref());
            let current = ids.try_next().expect("current");
            let foreign = ids.try_next().expect("foreign");
            assert!(current != foreign);
            for (id, bytes, span) in [
                (current, b"prefixpongtrailer".as_slice(), 6..10),
                (foreign, b"foreign", 0..7),
            ] {
                let shared = Shared::try_copy(bytes).expect("request");
                let pointer = shared.as_ref()[span.clone()].as_ptr();
                let resident = shared.resident();
                let body = request::Bytes::from_shared(id, shared);
                let (selected, owner) = Tracker::no_alloc(|| {
                    let body = if id == current {
                        let rejected = body.project(6..64).err().expect("range");
                        let (body, error) = rejected.into_parts();
                        assert_eq!((error.start(), error.end(), error.len()), (6, 64, 17));
                        assert_eq!(body.as_slice(), bytes);
                        assert!(body.id() == id);
                        body.project(span.clone()).ok().expect("projection")
                    } else {
                        body
                    };
                    <_ as Body<'_>>::try_prepare(body)
                        .expect("prepare")
                        .expect("nonempty")
                });
                assert!(selected == id);
                assert_eq!(owner.as_ref(), &bytes[span]);
                assert_eq!(owner.as_ref().as_ptr(), pointer);
                assert_eq!(owner.resident(), resident);
                let input = <request::Bytes<'_> as Body<'_>>::store::<false, (), Destination>(
                    Some((selected, owner)),
                    (),
                    Some(current),
                );
                assert_eq!(input, id == current);
            }
        })
        .expect("native lifecycle");
}

#[test]
fn releases_empty_response() {
    let body = Vec::<u8>::with_capacity(1);
    let measure = Tracker::begin();
    let prepared = <_ as Body<'_>>::try_prepare(body).expect("prepare empty body");
    assert_eq!(measure.finish().deallocations, 1);
    assert!(prepared.is_none());
}

#[test]
fn empty_owner_is_returned() {
    assert!(matches!(Chunk::try_new(Shared::new()), Err(empty) if empty.owner().is_empty()));
}

#[test]
fn defers_request_owner() {
    let shared = Shared::try_copy(b"request").expect("request");
    let pointer = shared.as_ref().as_ptr();
    let mut owner: Option<Data<'_>> = Data::new(shared.into());
    let prepared = <_ as Body<'_>>::try_prepare(&mut owner).expect("prepare borrowed request");
    let bytes = prepared
        .as_ref()
        .and_then(Data::contiguous)
        .expect("single");
    assert_eq!(bytes, b"request");
    assert_eq!(bytes.as_ptr(), pointer);
    assert_eq!(
        owner
            .as_ref()
            .and_then(Data::contiguous)
            .map(<[u8]>::as_ptr),
        Some(pointer)
    );
}

#[test]
fn retains_request_slice() {
    let shared = Shared::try_copy(b"abcdef").expect("request");
    let pointer = shared.as_ref()[1..].as_ptr();
    let mut owner: Data<'_> = Data::new(shared.into()).expect("nonempty");
    let input = View::new(&mut owner, 0)
        .expect("first segment")
        .project(1..5)
        .expect("request range");
    let part = <_ as Body<'_>>::try_prepare(input)
        .expect("prepare request range")
        .expect("nonempty range");
    let body = Data::from(part);
    let bytes = body.contiguous().expect("single");
    assert_eq!(bytes, b"bcde");
    assert_eq!(bytes.as_ptr(), pointer);
}

#[test]
fn retains_head_offsets() {
    let shared = Shared::try_copy(b"GET /items HTTP/1.1\r\n\r\n").expect("request head");
    let pointer = shared.as_ref()[4..10].as_ptr();
    let mut owner = Shared::<resident::State<'_>>::from(shared);
    let body = Tracker::no_alloc(|| {
        let input = Input::from(&mut owner)
            .project(0, 4..10)
            .expect("head range");
        let bytes = input.as_ref();
        assert_eq!((bytes.as_ptr(), bytes), (pointer, b"/items".as_slice()));
        <_ as Body<'_>>::try_prepare(input)
            .expect("prepare head range")
            .expect("nonempty head")
    });
    drop(owner);
    assert_eq!(body.as_ref(), b"/items");
    assert_eq!(body.as_ref().as_ptr(), pointer);
}

#[test]
fn copies_foreign_borrow() {
    let foreign = Vec::from(&b"foreign"[..]);
    let body = <_ as Body<'_>>::try_prepare(foreign.as_slice())
        .expect("prepare foreign borrow")
        .expect("nonempty borrow");
    assert_eq!(body.as_ref(), b"foreign");
    assert_ne!(body.as_ref().as_ptr(), foreign.as_ptr());
}

#[test]
fn keeps_segments() {
    let parts = [b"abc", b"def"].map(|bytes| Shared::try_copy(bytes).expect("segment"));
    let pointers = parts.each_ref().map(|part| part.as_ref().as_ptr());
    let [mut request, tail]: [Option<Data<'_>>; 2] = parts.map(|part| Data::new(part.into()));
    Data::try_extend(&mut request, tail.expect("nonempty")).expect("join");
    for borrowed in [true, false] {
        let source = if borrowed {
            <_ as Body<'_>>::try_prepare(&mut request).expect("borrow")
        } else {
            &mut request
        };
        let pair = source.as_ref().expect("nonempty request");
        assert_eq!(pair.count().get(), 2);
        assert!(pair.into_iter().map(|part| part.as_ptr()).eq(pointers));
    }
    let body = <_ as Body<'_>>::try_prepare(request.expect("returned")).expect("consume");
    assert_eq!(body.count().get(), 2);
    assert!((&body).into_iter().map(|part| part.as_ptr()).eq(pointers));
}
