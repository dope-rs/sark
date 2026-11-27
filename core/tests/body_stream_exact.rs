pub mod common;

use std::{mem::MaybeUninit, num::NonZero, task::Poll};
use sark_core::body::{self, Receiving, Segmented, admit::Finished, credit, credit::raw::Account};

#[test]
fn counts_discarded_total() {
    for counted in [0, 1, 3] {
        Account::new().scope(|mut ledger| {
            let mut storage = MaybeUninit::uninit();
            let (mut body, finished) = common::start::<(), _>(
                &mut storage, common::discarded(3, Some(3)).expect("admitted body"), &ledger,
            );
            // SAFETY: this loan exclusively owns the initialized receiver.
            unsafe { body.as_mut_ptr().as_mut() }.discard(counted).expect("discarded prefix");
            // SAFETY: both phase layouts belong to the same full root.
            let failure = unsafe { Receiving::<()>::close_exact_at(body, finished, 2) }
                .err().expect("short total must reject completion");
            let (body, error) = failure.into_parts();
            assert_eq!(error, if counted == 3 {
                body::Error::SegmentMismatch
            } else {
                body::Error::LengthMismatch { actual: 2, declared: 3 }
            });
            // SAFETY: common::start retains both full layouts at this base.
            let body = unsafe { Receiving::<()>::close_exact_at(body, finished, 3) }
                .map_err(|failure| failure.into_parts().1).expect("complete logical total");
            assert_eq!(body.get().len(), 3);
            assert!(ledger.retained().is_empty());
            assert!(Receiving::release(body).try_abandon(&mut ledger, credit::Disabled).is_ok());
        });
    }
}

#[test]
fn retained_total_preserves_credit() {
    Account::new().scope(|mut ledger| {
        let mut storage = MaybeUninit::uninit();
        let (mut body, finished) = common::start::<Segmented, _>(
            &mut storage, common::retained(3).expect("admitted body"), &ledger,
        );
        assert!(common::seed(&mut body, &mut ledger, &mut credit::Disabled).is_ok());
        // SAFETY: the issuing union owns both complete receiver layouts.
        let failure = unsafe { Receiving::<Segmented>::close_exact_at(body, finished, 2) }
            .err().expect("retained total must match the stored bytes");
        let (body, error) = failure.into_parts();
        assert_eq!(error, body::Error::SegmentMismatch);
        assert_eq!(body.get().len(), 3);
        assert_eq!(ledger.retained(), common::CREDIT);
        // SAFETY: rejection returned the unchanged owner of this same root.
        let mut body = unsafe { Receiving::<Segmented>::close_exact_at(body, finished, 3) }
            .map_err(|failure| failure.into_parts().1).expect("exact retained total");
        assert!(matches!(Receiving::<Segmented, Finished>::step_finished(
            body.reborrow(), &mut ledger, &mut credit::Disabled, NonZero::<usize>::MIN,
        ), Poll::Ready(Ok(()))));
        let (source, released) = Receiving::finish(body, ());
        released.admit(&mut ledger, &mut credit::Disabled);
        assert_eq!(source.contiguous(), Some(b"abc".as_slice()));
        assert!(ledger.retained().is_empty());
    });
}
