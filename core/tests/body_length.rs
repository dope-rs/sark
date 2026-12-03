use sark_core::body::flow;
pub mod common;
use common::BodyStorage;
use sark_core::{
    body::{
        Error,
        admit::{Length, Plan, Retention, Start},
        credit,
        credit::raw::Account,
    },
    manifold::stream::Boundary,
};
use std::{convert::Infallible, mem::MaybeUninit};

#[test]
fn rejects_body_overruns() {
    for (max, declared, expected) in [
        (
            16,
            Length::Known(4),
            Error::LengthMismatch {
                actual: 5,
                declared: 4,
            },
        ),
        (
            4,
            Length::Unknown,
            Error::TooLarge {
                actual: 5,
                limit: 4,
            },
        ),
    ] {
        let mut open = Plan::new(Retention::Discarded, max, declared)
            .try_open(usize::MAX)
            .expect("open discarded input");
        assert_eq!(open.advance(5), Err(expected));
        assert_eq!(open.len(), 0);
    }
}

#[test]
fn declared_underrun_first() {
    Account::new().scope(|mut ledger| {
        let mut open = Plan::new(Retention::Discarded, 16, Length::Known(4))
            .try_open(usize::MAX)
            .expect("declared input must remain open");
        open.advance(3).expect("admitted discarded prefix");
        let mut storage = MaybeUninit::uninit();
        let (body, finished) = BodyStorage::<()>::start(&mut storage, open, &ledger);
        drop(body.into_uninit());
        // SAFETY: BodyStorage::start returned the complete root and the narrow loan has ended.
        let error =
            unsafe { flow::raw::Receiver::<'_, (), (), Infallible>::close_at(finished.cast()) }
                .err()
                .expect("declared underrun must reject completion");
        let body = unsafe {
            ledger
                .bind_mut(&mut *finished.cast::<flow::raw::Receiver<'_, (), (), Infallible>>())
                .into_slot()
        };
        assert_eq!(
            error,
            Error::LengthMismatch {
                actual: 3,
                declared: 4
            }
        );
        assert_eq!(body.len(), 3);
        assert!(ledger.retained().is_empty());
        assert!(
            body.release()
                .try_abandon(&mut ledger, credit::Disabled)
                .is_ok()
        );
    });
}

#[test]
fn declared_over_limit() {
    let start = Plan::new(Retention::Discarded, 4, Length::Known(8)).try_open(usize::MAX);
    assert!(matches!(
        start,
        Err(Error::TooLarge {
            actual: 8,
            limit: 4
        })
    ));
}

#[test]
fn finished_rejects_length() {
    let start =
        Plan::new(Retention::Discarded, 4, Length::Known(1)).try_start(usize::MAX, Boundary::End);
    assert!(matches!(
        start,
        Err(Error::LengthMismatch {
            actual: 0,
            declared: 1
        })
    ));
}

#[test]
fn limit_precedes_finished() {
    let start = Plan::new(Retention::Discarded, 4, Length::Known(8)).try_start(4, Boundary::End);
    assert!(matches!(
        start,
        Err(Error::TooLarge {
            actual: 8,
            limit: 4
        })
    ));
}

#[test]
fn finished_accepts_empty() {
    let absent = Plan::new(Retention::Discarded, 4, Length::Unknown).try_start(4, Boundary::End);
    let zero = Plan::new(Retention::Discarded, 4, Length::Known(0)).try_start(4, Boundary::End);
    assert!(matches!(absent, Ok(Start::Finished(_))));
    assert!(matches!(zero, Ok(Start::Finished(_))));
}

#[test]
fn admit_declared_length() {
    let short = Plan::new(Retention::Discarded, 8, Length::Known(4)).try_admit(8, 3);
    assert!(matches!(
        short,
        Err(Error::LengthMismatch {
            actual: 3,
            declared: 4
        })
    ));
    let exact = Plan::new(Retention::Discarded, 8, Length::Known(4))
        .try_admit(8, 4)
        .expect("complete declared body");
    assert_eq!(exact.len(), 4);
    assert_eq!(exact.bound(), 4);
}

#[test]
fn overflow_keeps_operands() {
    let mut open = Plan::new(Retention::Discarded, usize::MAX, Length::Unknown)
        .try_open(usize::MAX)
        .expect("unbounded input");
    assert_eq!(open.advance(usize::MAX), Ok(()));
    assert_eq!(
        open.advance(1),
        Err(Error::Overflow {
            current: usize::MAX,
            added: 1
        })
    );
    assert_eq!(open.len(), usize::MAX);
}

#[test]
fn admit_keeps_policy() {
    for mode in [Retention::Retained, Retention::Discarded] {
        for length in [Length::Known(3), Length::Unknown] {
            let open = Plan::new(mode, 8, length)
                .try_open(4)
                .expect("admitted policies");
            assert!(open.retention() == mode);
            assert_eq!(
                open.bound(),
                match length {
                    Length::Known(value) => value,
                    Length::Unknown => 4,
                }
            );
        }
    }
}
