pub mod common;
use o3::mem::slot;
use sark_core::{
    body::{
        Body,Error, Release as _,
        admit::{Length, Plan, Retention, Start},
        credit,
        credit::raw::Account,
    },
    manifold::stream::Boundary,
};
use std::mem::MaybeUninit;

#[test]
fn rejects_body_overruns() {
    for (max, declared, expected) in [
        (
            16,
            Some(4),
            Error::LengthMismatch {
                actual: 5,
                declared: 4,
            },
        ),
        (
            4,
            None,
            Error::TooLarge {
                actual: 5,
                limit: 4,
            },
        ),
    ] {
        let open = common::discarded(max, declared).expect("open discarded input");
        let mut storage = MaybeUninit::uninit();
        let mut body = Body::<'_, ()>::start(slot::raw::Vacant::new(&mut storage), (), (), open)
            .expect("infallible discarded codec");
        assert_eq!(body.get_mut().discard(5), Err(expected));
        assert_eq!(body.len(), 0);
    }
}

#[test]
fn declared_underrun_first() {
    Account::new().scope(|mut ledger| {
        let open = common::discarded(16, Some(4)).expect("declared input must remain open");
        let mut storage = MaybeUninit::uninit();
        let (mut body, finished) = common::start::<(), _>(&mut storage, open, &ledger);
        // SAFETY: the loan exclusively owns this initialized receiver.
        unsafe { body.as_mut_ptr().as_mut() }.discard(3).expect("admitted discarded prefix");
        // SAFETY: common::start returned both layouts from this same full root.
        let failure = unsafe { Body::<'_, ()>::close_at(body, finished) }
            .err().expect("declared underrun must reject completion");
        let (body, error) = failure.into_parts();
        assert_eq!(error, Error::LengthMismatch { actual: 3, declared: 4 });
        assert_eq!(body.get().len(), 3);
        assert!(ledger.retained().is_empty());
        assert!(Body::release(body).try_abandon(&mut ledger, credit::Disabled).is_ok());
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
    let open = common::discarded(usize::MAX, None).expect("unbounded input");
    let mut storage = MaybeUninit::uninit();
    let mut body = Body::<'_, ()>::start(slot::raw::Vacant::new(&mut storage), (), (), open)
        .expect("infallible discarded codec");
    assert_eq!(body.get_mut().discard(usize::MAX), Ok(()));
    assert_eq!(body.get_mut().discard(1), Err(Error::Overflow { current: usize::MAX, added: 1 }));
    assert_eq!(body.len(), usize::MAX);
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
