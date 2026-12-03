use core::mem::MaybeUninit;
use dope_test::alloc::Tracker;
use o3::{
    buffer::{hold, resident, segments, storage},
    mem::slot,
};
use sark_core::body::flow;
use sark_core::body::{
    self,
    admit::{Length, Plan, Retention},
};
use sark_http::payload::owned;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn empty_keeps_position() {
    let origin = &b"headnext"[4..];
    for bytes in [
        <body::Contiguous as flow::raw::Buffer<'_>>::empty_at(origin),
        <body::Segmented as flow::raw::Buffer<'_>>::empty_at(origin),
    ] {
        assert!(bytes.is_empty());
        assert_eq!(bytes.as_ptr(), origin.as_ptr());
    }
}

#[test]
fn segments_keep_owners() {
    let input = Vec::from(b"_ab__cde_");
    let bounds: [(u32, u32); 2] = [(1, 3), (5, 8)];
    let ranges = hold::raw::Set::try_new(input.as_slice(), &bounds, 5).expect("range admission");
    let (result, count) = Tracker::count(|| {
        <body::Segmented as flow::raw::Buffer<'_>>::ranges(ranges, Default::default(), 5)
    });
    let view = result
        .expect("segmented projection")
        .continue_value()
        .expect("borrowed body");
    assert_eq!(count, 0);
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
}

#[test]
fn contiguous_coalesces() {
    let mut source: Option<segments::raw::Data<'_>> =
        segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
            b"ab".as_slice(),
        ));
    segments::raw::Data::try_extend(
        &mut source,
        segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
            b"cde".as_slice(),
        ))
        .expect("second nonempty segment"),
    )
    .ok()
    .expect("two segments");
    let track = Plan::new(Retention::Retained, 5, Length::Known(5))
        .try_admit(5, 5)
        .expect("body admission");
    let body = track
        .try_body::<body::Contiguous, (), ()>(source.expect("nonempty source"))
        .ok()
        .expect("body storage");
    let mut storage = MaybeUninit::uninit();
    let body = slot::raw::Vacant::new(&mut storage).insert(body);
    let failure = Tracker::fail_after(0, || flow::raw::Receiver::complete(body))
        .err()
        .expect("coalescing must reject the exhausted allocation");
    let (body, error) = failure.into_parts();
    assert!(matches!(error, storage::AllocError::Exhausted(_)));
    let owner = flow::raw::Receiver::complete(body)
        .ok()
        .expect("contiguous projection");
    assert_eq!(owner.as_ref(), b"abcde");
}

#[test]
fn discarded_keeps_len() {
    let track = Plan::new(Retention::Discarded, 5, Length::Known(5))
        .try_admit(5, 5)
        .expect("discarded admission");
    let body = track
        .try_empty::<(), (), ()>(Default::default())
        .ok()
        .expect("discarded body");
    let mut storage = MaybeUninit::uninit();
    let body = slot::raw::Vacant::new(&mut storage).insert(body);
    let len = flow::raw::Receiver::complete(body)
        .ok()
        .expect("discarded projection");
    assert_eq!(len.len(), 5);
}

#[test]
fn retained_moves_storage() {
    let owner = storage::Shared::try_copy(b"retained").expect("storage allocation");
    let pointer = owner.as_ref().as_ptr();
    let source: segments::raw::Data<'_> =
        segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(owner))
            .expect("nonempty retained body");
    let track = Plan::new(Retention::Retained, 8, Length::Known(8))
        .try_admit(8, 8)
        .expect("retained admission");
    let body = track
        .try_body::<body::Contiguous, (), ()>(source)
        .ok()
        .expect("retained storage");
    let mut storage = MaybeUninit::uninit();
    let body = slot::raw::Vacant::new(&mut storage).insert(body);
    let (result, count) = Tracker::count(|| flow::raw::Receiver::complete(body));
    assert_eq!(count, 0);
    let owner = result.ok().expect("retained projection");
    assert_eq!(owner.as_ref().as_ptr(), pointer);
    assert_eq!(owner.as_ref().len(), 8);
}

#[test]
fn failure_keeps_borrow() {
    let input = Vec::from(b"_ab__cde_");
    let pointer = input.as_ptr();
    let bounds: [(u32, u32); 2] = [(1, 3), (5, 8)];
    let ranges = hold::raw::Set::try_new(input.as_slice(), &bounds, 5).expect("range admission");
    let failure = Tracker::fail_after(0, || {
        <body::Contiguous as flow::raw::Buffer<'_>>::ranges(ranges, Default::default(), 5)
    })
    .err()
    .expect("borrowed normalization allocation");
    assert!(matches!(
        failure,
        owned::Error::Build(storage::BuildError::Exhausted(_))
    ));
    assert_eq!(input, b"_ab__cde_");
    assert_eq!(input.as_ptr(), pointer);
    let ranges = hold::raw::Set::try_new(input.as_slice(), &bounds, 5).expect("range admission");
    let owner = <body::Contiguous as flow::raw::Buffer<'_>>::ranges(ranges, Default::default(), 5)
        .expect("fresh normalization")
        .break_value()
        .expect("copied ranges");
    assert_eq!(owner.as_ref(), b"abcde");
}

#[test]
fn admission_rejects_length() {
    let (result, count) =
        Tracker::count(|| Plan::new(Retention::Retained, 3, Length::Known(3)).try_admit(3, 4));
    assert_eq!(count, 0);
    assert!(matches!(
        result,
        Err(body::Error::LengthMismatch {
            actual: 4,
            declared: 3
        })
    ));
}

#[test]
fn completion_keeps_source() {
    let source = storage::Shared::try_copy(b"four").expect("body owner");
    let pointer = source.as_ref().as_ptr();
    let source: segments::raw::Data<'_> =
        segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(source))
            .expect("nonempty mismatched body");
    let track = Plan::new(Retention::Retained, 5, Length::Known(5))
        .try_admit(5, 5)
        .expect("body admission");
    let (result, count) = Tracker::count(|| track.try_body::<body::Contiguous, (), ()>(source));
    assert_eq!(count, 0);
    let failure = result.err().expect("retained length rejection");
    let ((track, source), error) = failure.into_parts();
    assert!(matches!(error, body::Error::SegmentMismatch));
    assert_eq!((track.len(), track.bound()), (5, 5));
    assert!(track.retention() == Retention::Retained);
    assert_eq!(source.contiguous().map(<[u8]>::as_ptr), Some(pointer));
    assert_eq!(source.contiguous(), Some(b"four".as_slice()));
}
