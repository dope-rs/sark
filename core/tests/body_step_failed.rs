pub mod common;

use std::{cell::Cell, mem::ManuallyDrop, num::NonZero};
use o3::buffer::{pool, resident, segments};
use sark_core::{
    body::{
        self, Build as _, credit, credit::raw::Account, flow::{self, Construction},
        stream::{Drive, Stream},
    },
    manifold::stream::Boundary,
};
use common::{CREDIT, ready::{BYTES, Failed, Invalid, Ready}, trace::Trace};

#[test]
fn retains_failed_owner() {
    for released in [
        credit::Amount::default(),
        credit::Amount::new(4, segments::Count::ONE),
    ] {
        Account::new().scope(|mut ledger| {
            let dropped = Cell::new((0, 0));
            let pool = pool::Pool::try_new(1, 8).expect("one input slot");
            let source = pool.try_copy(BYTES).expect("input fits").expect("vacant slot");
            let buffer = common::retain(
                common::retained(3).expect("admitted body"),
                resident::Shared::from(source.into_shared()), &mut ledger,
            );
            let (state, storage) = unsafe { ledger.store(buffer) }.into_parts();
            let mut body = ManuallyDrop::new(Stream::from_parts(
                state, Construction::new(Failed::new(&dropped, released)),
            ));
            body.try_seed(storage, Boundary::End).expect("retained input seeds once");
            let loan = unsafe { ledger.bind_mut(&mut *body) };
            let Drive::Failed { loan, error } = Stream::try_step(
                loan, &mut ledger, &mut credit::Disabled, NonZero::<usize>::MIN,
            ) else { panic!("failed construction retains exact owner and error"); };
            let expected = if released.is_empty() {
                flow::Error::Build(Invalid)
            } else {
                flow::Error::Release {
                    build: Invalid,
                    error: credit::Error::ByteUnderflow {
                        scope: credit::Scope::Request, current: 3, removed: 4,
                    },
                }
            };
            assert_eq!(error, expected);
            assert_eq!(dropped.get(), (0, 0));
            assert_eq!(pool.available(), 0);
            assert_eq!(ledger.retained(), CREDIT);
            assert!(Stream::abandon(
                unsafe { loan.into_slot() }, &mut ledger, credit::Disabled,
            ).is_ok());
            assert_eq!(dropped.get(), (1, 1));
            assert_eq!(pool.available(), 1);
            assert!(ledger.retained().is_empty());
        });
    }
}

#[test]
fn rejects_ready_before_input_end_on_retry() {
    for boundary in [Boundary::More, Boundary::End] {
        Account::new().scope(|mut ledger| {
            let valid = Cell::new(true);
            let pool = pool::Pool::try_new(1, 8).expect("one input slot");
            let source = pool.try_copy(BYTES).expect("input fits").expect("vacant slot");
            let buffer = common::retain(
                common::retained(BYTES.len()).expect("admitted body"),
                resident::Shared::from(source.into_shared()), &mut ledger,
            );
            let mut build = Ready::new(Ok(()), &valid);
            if boundary == Boundary::End {
                build.released = credit::Amount::new(4, segments::Count::ONE);
            }
            let (state, storage) = unsafe { ledger.store(buffer) }.into_parts();
            let mut body = ManuallyDrop::new(Stream::from_parts(state, Construction::new(build)));
            body.try_seed(storage, boundary).expect("retained input seeds once");
            let mut evidence = Trace::default();
            let loan = unsafe { ledger.bind_mut(&mut *body) };
            match Stream::try_step(loan, &mut ledger, &mut evidence, NonZero::<usize>::MIN) {
                Drive::Rejected { error: body::Error::InputIncomplete, .. }
                    if boundary == Boundary::More => {}
                Drive::Failed { error, .. } if boundary == Boundary::End => {
                    assert_eq!(error, flow::Error::Credit(credit::Error::ByteUnderflow {
                        scope: credit::Scope::Request, current: 3, removed: 4,
                    }));
                }
                _ => panic!("incorrect failure"),
            }
            assert!(evidence.changes.is_empty());
            assert_eq!(ledger.retained(), CREDIT);
            assert_eq!(pool.available(), 0);
            let loan = unsafe { ledger.bind_mut(&mut *body) };
            match Stream::try_step(loan, &mut ledger, &mut evidence, NonZero::<usize>::MIN) {
                Drive::Rejected { error: body::Error::InputIncomplete, .. }
                    if boundary == Boundary::More => {}
                Drive::Ready(_) if boundary == Boundary::End => {
                    assert!(evidence.changes == [credit::Mutation::BuildReady]);
                }
                _ => panic!("incorrect retry"),
            }
            let loan = unsafe { ledger.bind_mut(&mut *body) };
            let release = Stream::into_release(unsafe { loan.into_slot() });
            assert!(matches!(
                release.try_discard(&mut ledger, &mut evidence), credit::Discard::Applied,
            ));
            assert_eq!(pool.available(), 1);
            assert!(ledger.retained().is_empty());
            assert!(evidence.changes[usize::from(boundary == Boundary::End)..] == [
                credit::Mutation::Released { credit: CREDIT, disposition: credit::Disposition::Discarded },
            ]);
        });
    }
}
