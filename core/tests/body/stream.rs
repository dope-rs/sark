use crate::common;
use common::Ingress;
use sark_core::body::flow;

use sark_core::body::{
    self, Segmented,
    admit::{Length, Plan, Retention},
    credit::{self, Account},
};

use std::{convert::Infallible, num::NonZero, task::Poll};

#[test]
fn counts_discarded_total() {
    for (counted, prefix) in [(0, None), (1, Some(b"a".into())), (3, Some(b"abc".into()))] {
        Account::new().scope(|mut ledger| {
            let open = Plan::new(Retention::Discarded, 3, Length::Known(3))
                .try_open(usize::MAX)
                .expect("admitted body");
            let mut body = ledger.start::<(), (), Infallible>(open);
            if let Some(source) = prefix {
                let result = Ingress::try_seed(
                    body.borrow(),
                    &mut ledger,
                    &mut credit::Disabled,
                    [Some(source)],
                );
                assert!(matches!(result, Ok([Ok(n)]) if n == counted));
            }
            assert_eq!(body.len(), counted);
            let result = body.borrow().try_exact(2);
            if counted == 3 {
                assert_eq!(result, Err(body::Error::SegmentMismatch));
            } else {
                result.expect("discarded total");
                let (open, error) = body.try_close().err().expect("underrun").into_parts();
                assert_eq!(
                    error,
                    body::Error::LengthMismatch {
                        actual: 2,
                        declared: 3,
                    }
                );
                body = open;
            }
            body.borrow().try_exact(3).expect("complete logical total");
            let body = body.try_close().ok().expect("declared total");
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
        let mut body = Ingress::try_three(3, &mut ledger, &mut credit::Disabled, b"abc".into())
            .expect("admitted body");
        assert_eq!(
            body.borrow().try_exact(2),
            Err(body::Error::SegmentMismatch)
        );
        assert_eq!(body.len(), 3);
        assert_eq!(ledger.retained(), common::CREDIT);
        body.borrow().try_exact(3).expect("exact retained total");
        let mut body = body.try_close().ok().expect("declared total");
        assert!(matches!(
            <Segmented as flow::Codec<'_>>::step_closed(
                body.borrow(),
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
