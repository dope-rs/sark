pub mod common;

use std::{cell::Cell, mem::ManuallyDrop};
use o3::buffer::{resident, segments::Shape};
use sark_core::body::{
    self, Build as _, admit, buffered, credit, credit::raw::Account,
    flow::Construction, stream::Stream,
};
use common::ready::Ready;

#[test]
fn counts_discarded_total() {
    let valid = Cell::new(true);
    for counted in [0, 1, 3] {
        Account::new().scope(|mut ledger| {
            let open = admit::Plan::new(admit::Retention::Discarded, 3, admit::Length::Known(3))
                .try_open(3).expect("admitted body");
            let mut body = ManuallyDrop::new(Stream::new(
                open, Construction::new(Ready::new(Ok(()), &valid)),
            ));
            body.try_discard(counted).expect("discard within declared length");
            if counted == 3 {
                assert_eq!(body.try_exact(2), Err(body::Error::SegmentMismatch));
            }
            body.try_exact(3).expect("final total includes previously counted input");
            let loan = unsafe { ledger.bind_mut(&mut *body) };
            assert!(Stream::abandon(
                unsafe { loan.into_slot() }, &mut ledger, credit::Disabled,
            ).is_ok());
        });
    }
    assert!(valid.get());
}

#[test]
fn buffered_total_preserves_credit_and_finishes_once() {
    for retention in [admit::Retention::Discarded, admit::Retention::Retained] {
        Account::new().scope(|mut ledger| {
            let open = admit::Plan::new(retention, 3, admit::Length::Known(3))
                .try_open(3).expect("admitted body");
            let mut body = buffered::State::<Shape<resident::Shared<'_>>, _>::start(open, &ledger);
            let retained = retention == admit::Retention::Retained;
            if retained {
                let limits = credit::Limits::new(3, 1);
                assert!(matches!(body.try_push(
                    &mut ledger, credit::Disabled,
                    Shape::from(resident::Shared::from(b"abc".as_slice())), limits, limits,
                ), buffered::Push::Accepted));
            }
            assert_eq!(body.try_exact(2), Err(if retained {
                body::Error::SegmentMismatch
            } else {
                body::Error::LengthMismatch { actual: 2, declared: 3 }
            }));
            body.try_exact(3).expect("admitted final total");
            assert_eq!(body.len(), 3);
            assert_eq!(ledger.retained().is_empty(), !retained);
            assert_eq!(body.try_exact(3), Err(body::Error::InputFinished));
            let body = body.try_finish(&mut ledger, &mut credit::Disabled)
                .expect("admitted total and storage remain usable");
            assert_eq!(body.len(), 3);
            assert_eq!(body.into_source().contiguous(), Some(if retained { &b"abc"[..] } else { &[] }));
            assert!(ledger.retained().is_empty());
        });
    }
}
