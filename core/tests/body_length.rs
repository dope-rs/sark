pub mod common;

use common::Ingress;
use sark_core::{
    body::{
        Error,
        admit::{Length, Plan, Retention, Start},
        credit::{self, Account},
        flow,
    },
    manifold::stream::Boundary,
};
use std::convert::Infallible;

#[test]
fn push_lengths() {
    let known = Length::Known(4);
    for (max, declared, chunk, expected) in [
        (
            16,
            known,
            b"abcde".into(),
            Err(Error::LengthMismatch {
                actual: 5,
                declared: 4,
            }),
        ),
        (
            4,
            Length::Unknown,
            b"abcde".into(),
            Err(Error::TooLarge {
                actual: 5,
                limit: 4,
            }),
        ),
        (16, known, b"abc".into(), Ok(3)),
    ] {
        let open = Plan::new(Retention::Discarded, max, declared)
            .try_open(usize::MAX)
            .expect("open discarded input");
        Account::new().scope(|mut ledger| {
            let mut body = ledger.start::<(), (), Infallible>(open);
            let [join] = Ingress::try_seed(
                body.borrow(),
                &mut ledger,
                &mut credit::Disabled,
                [Some(chunk)],
            )
            .expect("native metadata");
            let actual = match expected {
                Err(error) => {
                    assert!(matches!(join, Err(flow::PushError::Body(e)) if e == error));
                    assert_eq!(body.len(), 0);
                    assert!(ledger.retained().is_empty());
                    return;
                }
                Ok(len) => len,
            };
            assert!(matches!(join, Ok(n) if n == actual));
            let (body, error) = body.try_close().err().expect("underrun").into_parts();
            assert_eq!(
                error,
                Error::LengthMismatch {
                    actual,
                    declared: 4
                }
            );
            assert_eq!(body.len(), actual);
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
fn finished_boundary() {
    let end = Boundary::End;
    let declared = Plan::new(Retention::Discarded, 4, Length::Known(1));
    assert_eq!(
        declared.try_start(usize::MAX, end).err(),
        Some(Error::LengthMismatch {
            actual: 0,
            declared: 1
        })
    );
    assert_eq!(
        Plan::try_framed::<()>(Some(8), 4, usize::MAX, end).err(),
        Some(Error::TooLarge {
            actual: 8,
            limit: 4
        })
    );
    let zero = Plan::new(Retention::Discarded, 4, Length::Known(0));
    for start in [
        Plan::try_framed::<()>(None, 4, 4, end),
        zero.try_start(4, end),
    ] {
        assert!(matches!(start, Ok(Start::Finished(_))));
    }
}

#[test]
fn overflow_keeps_operands() {
    let open = Plan::new(Retention::Discarded, usize::MAX, Length::Known(usize::MAX))
        .try_open(usize::MAX)
        .expect("maximum length");
    Account::new().scope(|mut ledger| {
        let mut body = ledger.start::<(), (), Infallible>(open);
        body.borrow()
            .try_exact(usize::MAX - 1)
            .expect("discarded total");
        let (mut body, error) = body.try_close().err().expect("underrun").into_parts();
        assert_eq!(
            error,
            Error::LengthMismatch {
                actual: usize::MAX - 1,
                declared: usize::MAX,
            }
        );
        let result = Ingress::try_seed(
            body.borrow(),
            &mut ledger,
            &mut credit::Disabled,
            [Some(b"x".into()), Some(b"x".into())],
        );
        assert!(matches!(
            result,
            Ok([
                Ok(1),
                Err(flow::PushError::Body(Error::Overflow {
                    current: usize::MAX,
                    added: 1,
                }))
            ])
        ));
        assert_eq!(body.len(), usize::MAX);
        assert!(ledger.retained().is_empty());
    });
}

#[test]
fn admit_keeps_policy() {
    for mode in [Retention::Retained, Retention::Discarded] {
        for (length, bound) in [(Length::Known(3), 3), (Length::Unknown, 4)] {
            let open = Plan::new(mode, 8, length)
                .try_open(4)
                .expect("admitted policies");
            assert!(open.retention() == mode);
            assert_eq!(open.bound(), bound);
        }
    }
}
