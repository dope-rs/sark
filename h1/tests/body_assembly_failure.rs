pub mod common;

use common::body::Body;
use std::{mem::MaybeUninit, ptr};

use dope_test::alloc::Tracker;
use o3::buffer::storage::{AllocError, alloc::Error::Allocation};
use o3::mem::Rejected;
use sark_core::body::{Contiguous, Segmented, flow};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn completes_chunked_pages() {
    let body = Body::chunked();
    for retry in [false, true] {
        let activity = Tracker::begin();
        let mut storage = MaybeUninit::uninit();
        let (pages, len) = body
            .pages::<Contiguous>(&mut storage)
            .expect("complete chunked body");
        let address = ptr::from_ref(&*pages);
        let failure = Tracker::begin();
        let refusal = Tracker::refuse(0);
        let Err(rejected) =
            flow::Ingress::<'_, Contiguous>::complete(pages, Default::default(), len)
        else {
            panic!("two retained pages require normalization storage")
        };
        drop(refusal);
        let (pages, error) = rejected.into_parts();
        assert_eq!(failure.finish().deallocated_bytes, 0);
        assert_eq!(ptr::from_ref(&*pages), address);
        assert_eq!(flow::Ingress::<Contiguous>::retained_len(&*pages), len);
        assert!(matches!(error, AllocError::Alloc(Allocation(_))));
        if retry {
            let value = flow::Ingress::<'_, Contiguous>::complete(pages, Default::default(), len)
                .map_err(Rejected::discard)
                .expect("normalization after the injected failure");
            assert_eq!(value.as_ref().len(), len);
            assert!(value.as_ref().iter().all(|byte| *byte == b'a'));
        } else {
            drop(pages);
        }
        let activity = activity.finish();
        assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
    }

    let activity = Tracker::begin();
    let mut storage = MaybeUninit::uninit();
    let (pages, len) = body
        .pages::<Segmented>(&mut storage)
        .expect("complete chunked body");
    let done = Tracker::begin();
    let value = flow::Ingress::<'_, Segmented>::complete(pages, Default::default(), len)
        .map_err(Rejected::discard)
        .expect("segmented source transfer");
    let done = done.finish();
    assert_eq!((done.allocated_bytes, done.deallocated_bytes), (0, 0));
    let source = value.as_ref().expect("nonempty retained pages");
    assert_eq!(source.len().get(), len);
    assert!(source.into_iter().flatten().all(|byte| *byte == b'a'));
    let released = Tracker::begin();
    drop(value);
    assert!(released.finish().deallocated_bytes > 0);
    let activity = activity.finish();
    assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
}
