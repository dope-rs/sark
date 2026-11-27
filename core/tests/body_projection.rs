pub mod common;

use common::requests::Plan as _;
use dope_test::alloc::Tracker;
use o3::buffer::{hold::ranges, resident, segments::Source, storage};
use sark_core::body::{self, Policy as _, admit, admit::Retention};
use sark_http::{
    payload::owned,
    request::body::Ref,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn empty_projections_keep_the_input_position() {
    let origin = &b"headnext"[4..];
    for view in [
        Ref::from(body::Contiguous::empty_at(origin)),
        body::Segmented::empty_at(origin),
    ] {
        let bytes = view.as_slice().expect("borrowed empty body");
        assert!(bytes.is_empty());
        assert_eq!(bytes.as_ptr(), origin.as_ptr());
    }
    assert!(Ref::from(body::Discarded::empty_at(origin)).as_slice().is_none());
}

#[test]
fn segments_keep_owners() {
    let input = Vec::from(b"_ab__cde_");
    let ranges = [(1, 3), (5, 8)];
    let ranges = ranges::Set::try_new(input.as_slice(), &ranges, 5).expect("range admission");
    let source = Ref::from_ranges(&ranges);
    let (result, allocations) = Tracker::count(|| body::Segmented::fresh(source, (), 5));
    let view = result.expect("segmented projection").continue_value().expect("borrowed body");
    assert_eq!(allocations, 0);
    assert!(view.segments().eq([b"ab".as_slice(), b"cde".as_slice()]));
    assert_eq!(view.len(), 5);
    assert_eq!(view.segment(0).map(<[u8]>::as_ptr), Some(input[1..].as_ptr()));
}

#[test]
fn contiguous_coalesces() {
    let first = b"ab".as_slice();
    let second = b"cde".as_slice();
    let mut source = Source::from(resident::Shared::from(first));
    source.try_append(Source::from(resident::Shared::from(second))).expect("two segments");
    let body = Retention::Retained.plan(5).try_finish(5, 5, source).expect("body admission");
    let failure = Tracker::fail_after(0, || body::Contiguous::normalize(body.into_source(), 5))
        .err().expect("coalescing must reject the exhausted allocation");
    let (source, error) = failure.into_parts();
    assert!(matches!(error, storage::AllocError::Exhausted(_)));
    assert!(source.segments().map(<[u8]>::as_ptr)
        .eq([first.as_ptr(), second.as_ptr()]));
    let owner = body::Contiguous::normalize(source, 5).expect("contiguous projection");
    assert_eq!(owner.as_ref(), b"abcde");
}

#[test]
fn discarded_keeps_len() {
    let len = body::Discarded::normalize((), 5).expect("discarded projection");
    let view = Ref::from(len);
    assert_eq!(view.len(), 5);
    assert!(view.count().is_empty());
    assert!(view.as_slice().is_none());
    assert!(view.segments().next().is_none());
    std::assert_matches!(view.try_copy().err(), Some(owned::Error::Discarded));
}

#[test]
fn retained_moves_storage() {
    let owner = storage::Shared::try_copy(b"retained").expect("storage allocation");
    let pointer = owner.as_ptr();
    let source = Source::from(resident::Shared::from(owner));
    let body = Retention::Retained.plan(8).try_finish(8, 8, source).expect("retained admission");
    let (result, count) = Tracker::count(|| body::Contiguous::normalize(body.into_source(), 8));
    assert_eq!(count, 0);
    let owner = result.expect("retained projection");
    assert_eq!(owner.as_ref().as_ptr(), pointer);
    assert_eq!(owner.as_ref().len(), 8);
}

#[test]
fn fresh_failure_keeps_borrow() {
    let input = Vec::from(b"_ab__cde_");
    let ranges = [(1, 3), (5, 8)];
    let ranges = ranges::Set::try_new(input.as_slice(), &ranges, 5).expect("range admission");
    let source = Ref::from_ranges(&ranges);
    let failure = Tracker::fail_after(0, || body::Contiguous::fresh(source, (), 5))
        .err().expect("borrowed normalization allocation");
    assert!(matches!(failure, owned::Error::Storage(storage::AllocError::Exhausted(_))));
    assert_eq!(source.len(), 5);
    assert_eq!(source.segments().next(), Some(b"ab".as_slice()));
    assert_eq!(source.segment(0).map(<[u8]>::as_ptr), Some(input[1..].as_ptr()));
    let owner = body::Contiguous::fresh(source, (), 5)
        .expect("fresh normalization").break_value().expect("copied ranges");
    assert_eq!(owner.as_ref(), b"abcde");
}

#[test]
fn admission_returns_source() {
    let source = storage::Shared::try_copy(b"four").expect("body owner");
    let pointer = source.as_ptr();
    let source = Source::from(resident::Shared::from(source));
    let (result, allocs) = Tracker::count(|| Retention::Retained.plan(3).try_finish(3, 4, source));
    assert_eq!(allocs, 0);
    let failure = result.expect_err("declared length rejection");
    assert!(matches!(failure, admit::Error::Admission(_)));
    if let admit::Error::Admission(failure) = failure {
        let (source, error) = failure.into_parts();
        assert!(matches!(
            error,
            body::Error::LengthMismatch { actual: 4, declared: 3 }
        ));
        assert_eq!(source.contiguous().map(<[u8]>::as_ptr), Some(pointer));
        assert_eq!(source.contiguous(), Some(b"four".as_slice()));
    }
}

#[test]
fn completion_keeps_source() {
    let source = storage::Shared::try_copy(b"four").expect("body owner");
    let pointer = source.as_ptr();
    let source = Source::from(resident::Shared::from(source));
    let (result, allocs) = Tracker::count(|| Retention::Retained.plan(5).try_finish(5, 5, source));
    assert_eq!(allocs, 0);
    let failure = result.expect_err("retained length rejection");
    assert!(matches!(failure, admit::Error::Storage(_)));
    if let admit::Error::Storage(failure) = failure {
        let ((track, source), error) = failure.into_parts();
        assert!(matches!(error, body::Error::SegmentMismatch));
        assert_eq!((track.len(), track.bound()), (5, 5));
        assert!(track.retention() == Retention::Retained);
        assert_eq!(source.contiguous().map(<[u8]>::as_ptr), Some(pointer));
        assert_eq!(source.contiguous(), Some(b"four".as_slice()));
    }
}
