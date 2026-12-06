pub mod common;

use common::body::streamed;
use std::{mem::MaybeUninit, ptr};

use dope_test::alloc::Tracker;
use o3::{buffer::storage, mem::Rejected};
use sark_core::body::{Contiguous, Segmented, flow, ingress};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn keeps_cause_and_owner() {
    for retry in [false, true] {
        let (_, activity) = Tracker::activity(|| {
            let mut storage = MaybeUninit::uninit();
            let mut ranges = ingress::Ranges::default();
            let (pages, len) = streamed::<Contiguous>(&mut storage, &mut ranges);
            let address = ptr::from_ref(&*pages);
            let failure = Tracker::begin();
            // SAFETY: the parser completed and flushed this unchanged owner and admitted len.
            let rejected = Tracker::fail_after(0, || unsafe {
                flow::raw::Ingress::<'_, Contiguous>::complete(pages, Default::default(), len)
            })
            .expect_err("two retained pages require normalization storage");
            let (pages, error) = rejected.into_parts();
            assert_eq!(failure.finish().deallocated_bytes, 0);
            assert_eq!(ptr::from_ref(&*pages), address);
            assert_eq!(flow::raw::Ingress::<Contiguous>::retained_len(&*pages), len);
            assert!(matches!(error, storage::AllocError::Exhausted(_)));
            if retry {
                // SAFETY: rejection returned the same completed and flushed parent unchanged.
                let value = unsafe {
                    flow::raw::Ingress::<'_, Contiguous>::complete(pages, Default::default(), len)
                }
                .map_err(Rejected::discard)
                .expect("normalization after the injected failure");
                assert_eq!(value.as_ref().len(), len);
                assert!(value.as_ref().iter().all(|byte| *byte == b'a'));
                drop(value);
            } else {
                drop(pages);
            }
            drop(ranges);
        });
        assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
    }
}

#[test]
fn transfers_owners() {
    let (_, activity) = Tracker::activity(|| {
        let mut storage = MaybeUninit::uninit();
        let mut ranges = ingress::Ranges::default();
        let (pages, len) = streamed::<Segmented>(&mut storage, &mut ranges);
        // SAFETY: the parser completed and flushed this unchanged owner and admitted len.
        let (value, done) = Tracker::activity(|| unsafe {
            flow::raw::Ingress::<'_, Segmented>::complete(pages, Default::default(), len)
        });
        let value = value
            .map_err(Rejected::discard)
            .expect("segmented source transfer");
        assert_eq!((done.allocated_bytes, done.deallocated_bytes), (0, 0));
        let source = value.as_ref().expect("nonempty retained pages");
        assert_eq!(source.len().get(), len);
        assert!(source.into_iter().flatten().all(|byte| *byte == b'a'));
        drop(ranges);
        let ((), released) = Tracker::activity(|| drop(value));
        assert!(released.deallocated_bytes > 0);
    });
    assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
}
