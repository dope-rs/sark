pub mod common;

use common::Ingress;
use core::mem::MaybeUninit;
use dope_test::alloc::Tracker;
use o3::buffer::storage::{AllocError, alloc::Error::Allocation};
use o3::{
    buffer::{hold, segments::raw::Data, storage},
    mem::slot,
};
use sark_core::body::{
    self, Contiguous, Segmented,
    admit::{Length, Plan, Retention},
    flow::{self, Buffer as _},
};
use sark_core::route::Reject;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn empty_keeps_position() {
    let origin = &b"headnext"[4..];
    for bytes in [Contiguous::empty_at(origin), Segmented::empty_at(origin)] {
        assert!(bytes.is_empty());
        assert_eq!(bytes.as_ptr(), origin.as_ptr());
    }
}

#[test]
fn disjoint_ranges() {
    let input = Vec::from(b"_ab__cde_");
    let pointer = input.as_ptr();
    let bounds: [(u32, u32); 2] = [(1, 3), (5, 8)];
    let ranges = hold::raw::Set::try_new(input.as_slice(), &bounds, 5).expect("range admission");
    let view = Tracker::no_alloc(|| Segmented::ranges(ranges, Default::default(), 5))
        .expect("segmented projection")
        .continue_value()
        .expect("borrowed body");
    assert!(
        view.iter()
            .map(|part| part.as_slice())
            .eq([b"ab".as_slice(), b"cde".as_slice()])
    );
    assert_eq!(view.len(), 5);
    assert_eq!(
        view.get(0).map(|part| part.as_slice().as_ptr()),
        Some(input[1..].as_ptr())
    );

    let result = Tracker::fail_after(0, || Contiguous::ranges(view, Default::default(), 5));
    let Err(error @ AllocError::Alloc(Allocation(_))) = result else {
        panic!("expected allocation failure");
    };
    assert_eq!(flow::Failure::reject(&error), Reject::Unavailable);
    assert_eq!(input, b"_ab__cde_");
    assert_eq!(input.as_ptr(), pointer);
    let ranges = hold::raw::Set::try_new(input.as_slice(), &bounds, 5).expect("range admission");
    let owner = Contiguous::ranges(ranges, Default::default(), 5)
        .expect("fresh normalization")
        .break_value()
        .expect("copied ranges");
    assert_eq!(owner.as_ref(), b"abcde");
}

#[test]
fn contiguous_coalesces() {
    let mut source = Data::new(b"ab".as_slice().into());
    let second = Data::new(b"cde".as_slice().into()).expect("second nonempty segment");
    Data::try_extend(&mut source, second).expect("two segments");
    let track = Ingress::try_track(Retention::Retained, 5).expect("body admission");
    let body = track
        .try_body::<Contiguous, (), ()>(source.expect("nonempty source"))
        .expect("body storage");
    let mut storage = MaybeUninit::uninit();
    let body = slot::Vacant::new(&mut storage).insert(body);
    let Err(failure) = Tracker::fail_after(0, || flow::Receiver::complete(body)) else {
        panic!("coalescing must return the buffered receiver");
    };
    let (body, error) = failure.into_parts();
    assert!(matches!(error, AllocError::Alloc(Allocation(_))));
    let owner = flow::Receiver::complete(body)
        .ok()
        .expect("contiguous projection");
    assert_eq!(owner.as_ref(), b"abcde");
}

#[test]
fn discarded_keeps_len() {
    let track = Ingress::try_track(Retention::Discarded, 5).expect("discarded admission");
    let body = track
        .try_empty::<(), (), ()>(Default::default())
        .expect("discarded body");
    let mut storage = MaybeUninit::uninit();
    let body = slot::Vacant::new(&mut storage).insert(body);
    let len = flow::Receiver::complete(body)
        .ok()
        .expect("discarded projection");
    assert_eq!(len.len(), 5);
}

#[test]
fn retained_moves_storage() {
    let owner = storage::Shared::try_copy(b"retained").expect("storage allocation");
    let pointer = owner.as_ref().as_ptr();
    let source = Data::new(owner.into()).expect("nonempty retained body");
    let track = Ingress::try_track(Retention::Retained, 8).expect("retained admission");
    let body = track
        .try_body::<Contiguous, (), ()>(source)
        .expect("retained storage");
    let mut storage = MaybeUninit::uninit();
    let body = slot::Vacant::new(&mut storage).insert(body);
    let owner = Tracker::no_alloc(|| flow::Receiver::complete(body))
        .ok()
        .expect("retained projection");
    assert_eq!(owner.as_ref().as_ptr(), pointer);
    assert_eq!(owner.as_ref().len(), 8);
}

#[test]
fn admit_declared_length() {
    let discard = Plan::new(Retention::Discarded, 8, Length::Known(4));
    let retained = Plan::new(Retention::Retained, 3, Length::Known(3));
    for (plan, limit, actual, declared) in [(&discard, 8, 3, 4), (&retained, 3, 4, 3)] {
        let result = Tracker::no_alloc(|| plan.try_admit(limit, actual));
        assert_eq!(
            result.err(),
            Some(body::Error::LengthMismatch { actual, declared })
        );
    }
    let exact = discard.try_admit(8, 4).expect("complete declared body");
    assert_eq!((exact.len(), exact.bound()), (4, 4));
}

#[test]
fn completion_keeps_source() {
    let source = storage::Shared::try_copy(b"four").expect("body owner");
    let pointer = source.as_ref().as_ptr();
    let source = Data::new(source.into()).expect("nonempty mismatched body");
    let track = Ingress::try_track(Retention::Retained, 5).expect("body admission");
    let result = Tracker::no_alloc(|| track.try_body::<Contiguous, (), ()>(source));
    let Err(failure) = result else {
        panic!("retained length rejection");
    };
    let ((track, source), error) = failure.into_parts();
    assert!(matches!(error, body::Error::SegmentMismatch));
    assert_eq!((track.len(), track.bound()), (5, 5));
    assert!(track.retention() == Retention::Retained);
    assert_eq!(source.contiguous().map(<[u8]>::as_ptr), Some(pointer));
    assert_eq!(source.contiguous(), Some(b"four".as_slice()));
}
