use sark_core::body::flow;
pub mod common;
use common::BodyStorage;

use sark_core::body::{
    self, Segmented,
    admit::{Finished, Length, Plan, Retention},
    credit,
    credit::raw::Account,
};

use std::{convert::Infallible, mem::MaybeUninit, num::NonZero, task::Poll};

#[test]
fn counts_discarded_total() {
    for counted in [0, 1, 3] {
        Account::new().scope(|mut ledger| {
            let mut storage = MaybeUninit::uninit();
            let mut open = Plan::new(Retention::Discarded, 3, Length::Known(3))
                .try_open(usize::MAX)
                .expect("admitted body");
            open.advance(counted).expect("discarded prefix");
            let body = BodyStorage::<()>::start(&mut storage, open, &ledger);
            body.into_uninit();
            let finished = storage.as_mut_ptr();
            // SAFETY: both phase layouts belong to the same full root; its body loan ended.
            let error = unsafe {
                flow::raw::Receiver::<'_, (), (), Infallible>::close_exact(finished.cast(), 2)
            }
            .expect_err("short total must reject completion");
            assert_eq!(
                error,
                if counted == 3 {
                    body::Error::SegmentMismatch
                } else {
                    body::Error::LengthMismatch {
                        actual: 2,
                        declared: 3,
                    }
                }
            );
            // SAFETY: The original union retains both full layouts at this base.
            unsafe {
                flow::raw::Receiver::<'_, (), (), Infallible>::close_exact(finished.cast(), 3)
            }
            .expect("complete logical total");
            let body = unsafe {
                ledger
                    .bind_mut(
                        &mut *finished
                            .cast::<flow::raw::Receiver<'_, (), (), Infallible, Finished>>(),
                    )
                    .into_slot()
            };
            assert_eq!(body.len(), 3);
            assert!(ledger.retained().is_empty());
            assert!(
                body.release()
                    .try_abandon(&mut ledger, credit::Disabled)
                    .is_ok()
            );
        });
    }
}

#[test]
fn retained_keeps_credit() {
    Account::new().scope(|mut ledger| {
        let mut storage = MaybeUninit::uninit();
        let mut body = BodyStorage::<Segmented>::start(
            &mut storage,
            BodyStorage::retained(3).expect("admitted body"),
            &ledger,
        );
        assert!(
            unsafe {
                BodyStorage::seed(&mut body, &mut ledger, &mut credit::Disabled, b"abc".into())
            }
            .is_ok()
        );
        body.into_uninit();
        let finished = storage.as_mut_ptr();
        // SAFETY: the issuing union owns both layouts and no narrow body loan remains.
        let error = unsafe {
            flow::raw::Receiver::<'_, Segmented, (), Infallible>::close_exact(finished.cast(), 2)
        }
        .expect_err("retained total must match the stored bytes");
        assert_eq!(error, body::Error::SegmentMismatch);
        assert_eq!(
            unsafe { &*finished.cast::<flow::raw::Receiver<'_, Segmented, (), Infallible>>() }
                .len(),
            3
        );
        assert_eq!(ledger.retained(), common::CREDIT);
        // SAFETY: rejection returned the unchanged owner of this same root.
        unsafe {
            flow::raw::Receiver::<'_, Segmented, (), Infallible>::close_exact(finished.cast(), 3)
        }
        .expect("exact retained total");
        let mut body = unsafe {
            ledger
                .bind_mut(&mut *finished.cast::<flow::raw::Receiver<
                    '_,
                    Segmented,
                    (),
                    Infallible,
                    Finished,
                >>())
                .into_slot()
        };
        assert!(matches!(
            <Segmented as flow::raw::Codec<'_>>::step_closed(
                body.reborrow(),
                &mut ledger,
                &mut credit::Disabled,
                NonZero::<usize>::MIN,
            ),
            Poll::Ready(Ok(()))
        ));
        assert!(
            body.release()
                .try_abandon(&mut ledger, credit::Disabled)
                .is_ok()
        );
        assert!(ledger.retained().is_empty());
    });
}
