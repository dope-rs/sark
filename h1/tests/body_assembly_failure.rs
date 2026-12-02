pub mod common;

use std::{mem::MaybeUninit, ptr};

use dope_test::alloc::Tracker;
use o3::{buffer::storage, mem::slot};
use sark_core::body::{
    Buffer, Contiguous, Segmented,
    ingress::{self, Ingress},
};
use sark_h1::wire::Failure;
use sark_http::h1::codec::canned;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn keeps_cause_and_owner() {
    for retry in [false, true] {
        let (_, activity) = Tracker::activity(|| {
            let mut storage = MaybeUninit::uninit();
            let mut root = (
                slot::raw::Vacant::new(&mut storage).insert(ingress::Pages::<Contiguous>::default()),
                ingress::Ranges::default(),
            );
            let len = common::body::streamed::<Contiguous>(root.0.get_mut(), &mut root.1);
            let address = ptr::from_ref(&*root.0);
            let failure = Tracker::begin();
            // SAFETY: the parser completed and flushed this unchanged owner and admitted len.
            let rejected = Tracker::fail_after(0, || unsafe {
                Ingress::<'_, Contiguous>::complete(root.0, (), len)
            })
            .err()
            .expect("two retained pages require normalization storage");
            let (pages, error) = rejected.into_parts();
            assert_eq!(failure.finish().deallocated_bytes, 0);
            assert_eq!(ptr::from_ref(&*pages), address);
            assert_eq!(pages.retained_len(), len);
            assert!(matches!(error, storage::AllocError::Exhausted(_)));
            assert_eq!(
                Failure::Route(<Contiguous as Buffer<'_>>::reject_buffered(&error))
                    .body()
                    .as_slice(),
                canned::SERVICE_UNAVAILABLE.as_slice(),
            );
            if retry {
                // SAFETY: rejection returned the same completed and flushed parent unchanged.
                let value = unsafe { Ingress::<'_, Contiguous>::complete(pages, (), len) }
                    .ok()
                    .expect("normalization after the injected failure");
                assert_eq!(value.as_ref().len(), len);
                assert!(value.as_ref().iter().all(|byte| *byte == b'a'));
                drop(value);
            } else {
                drop(pages);
            }
            drop(root.1);
        });
        assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
    }
}

#[test]
fn streamed_completion_transfers_owners() {
    let (_, activity) = Tracker::activity(|| {
        let mut storage = MaybeUninit::uninit();
        let mut root = (
            slot::raw::Vacant::new(&mut storage).insert(ingress::Pages::<Segmented>::default()),
            ingress::Ranges::default(),
        );
        let len = common::body::streamed::<Segmented>(root.0.get_mut(), &mut root.1);
        // SAFETY: the parser completed and flushed this unchanged owner and admitted len.
        let (value, completed) =
            Tracker::activity(|| unsafe { Ingress::<'_, Segmented>::complete(root.0, (), len) });
        let value = value.ok().expect("segmented source transfer");
        assert_eq!(
            (completed.allocated_bytes, completed.deallocated_bytes),
            (0, 0)
        );
        let source = value.as_ref().expect("nonempty retained pages");
        assert_eq!(source.len().get(), len);
        assert!(source.into_iter().flatten().all(|byte| *byte == b'a'));
        drop(root.1);
        let ((), released) = Tracker::activity(|| drop(value));
        assert!(released.deallocated_bytes > 0);
    });
    assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
}
