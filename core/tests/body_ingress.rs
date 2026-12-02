pub mod common;

use o3::buffer::storage::Shared;
use common::{CREDIT, LIMITS, trace::Trace};
use dope_test::alloc::Tracker;
use o3::buffer::{
    pool, resident,
    segments,
};
use sark_core::body::{
    self, Body, Release as _, Segmented, admit::Buffered, credit, credit::raw::Account,
};
use std::mem::MaybeUninit;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn failure_keeps_credit() {
    Account::new().scope(|mut ledger| {
        let mut storage = MaybeUninit::uninit();
        let (mut body, finished) = common::start::<Segmented, _>(
            &mut storage,
            common::retained(6).expect("unfinished body fixture"),
            &ledger,
        );
        let mut trace = Trace {
            changes: Vec::with_capacity(3),
        };
        let first = b"one".as_slice();
        let second = b"two".as_slice();
        let (accepted, allocations) = Tracker::count(|| {
            Body::<'_, Segmented>::append(
                &mut body.reborrow(),
                &mut ledger,
                &mut trace,
                segments::raw::Data::new(Shared::<resident::State<'_>>::from(first)),
                LIMITS,
                LIMITS,
            )
        });
        assert_eq!(allocations, 0);
        assert!(accepted.is_ok());
        let rejected = Tracker::fail_after(0, || {
            Body::<'_, Segmented>::append(
                &mut body.reborrow(),
                &mut ledger,
                &mut trace,
                segments::raw::Data::new(Shared::<resident::State<'_>>::from(second)),
                LIMITS,
                LIMITS,
            )
        });
        assert!(matches!(&rejected, Err(body::PushError::Codec(_))));
        if let Err(body::PushError::Codec(rejected)) = rejected {
            let (input, error) = rejected.into_parts();
            assert!(matches!(error, segments::assembly::Error::Metadata(_)));
            assert_eq!(
                input
                    .as_ref()
                    .and_then(|input| input.contiguous())
                    .map(<[u8]>::as_ptr),
                Some(second.as_ptr())
            );
            assert_eq!(body.get().len(), 3);
            assert_eq!(ledger.retained(), CREDIT);
            assert!(trace.changes == [credit::Mutation::Reserved(CREDIT)]);
            assert!(
                Body::<'_, Segmented>::append(
                    &mut body.reborrow(),
                    &mut ledger,
                    &mut trace,
                    input,
                    LIMITS,
                    LIMITS,
                )
                .is_ok()
            );
        }
        let total = ledger.retained();
        assert_eq!(total.bytes(), 6);
        assert_eq!(total.chunks().into_raw(), 2);
        // SAFETY: both phases occupy the full root issued by common::start.
        let body = unsafe { Body::<'_, Segmented>::into_body_at(body, finished.cast()) }
            .map_err(|failure| failure.into_parts().1)
            .expect("exact retained input");
        let owner =
            Body::<'_, Segmented, (), (), Buffered>::admit_at(body, &mut ledger, &mut trace);
        let source = body::flow::raw::complete::<Segmented, (), ()>(owner)
            .ok()
            .expect("segmented projection");
        assert!(
            source
                .iter()
                .flat_map(IntoIterator::into_iter)
                .map(<[u8]>::as_ptr)
                .eq([first.as_ptr(), second.as_ptr()])
        );
        assert!(ledger.retained().is_empty());
        assert!(
            trace.changes
                == [
                    credit::Mutation::Reserved(CREDIT),
                    credit::Mutation::Reserved(CREDIT),
                    credit::Mutation::Released {
                        credit: total,
                        disposition: credit::Disposition::Admitted
                    },
                ]
        );
    });
}

#[test]
fn abandon_then_reset() {
    let mut account = Account::new();
    account.scope(|mut ledger| {
        let mut storage = MaybeUninit::uninit();
        let (mut body, _) = common::start::<Segmented, _>(
            &mut storage,
            common::retained(3).expect("unfinished body fixture"),
            &ledger,
        );
        let mut trace = Trace::default();
        assert!(common::seed(&mut body, &mut ledger, &mut trace).is_ok());
        Body::release(body).discard(&mut trace);
        assert_eq!(ledger.retained(), CREDIT);
        assert!(
            trace.changes
                == [
                    credit::Mutation::Reserved(CREDIT),
                    credit::Mutation::Released {
                        credit: CREDIT,
                        disposition: credit::Disposition::Discarded
                    },
                ]
        );
    });
    assert_eq!(account.retained(), CREDIT);
    account = Account::new();
    assert!(account.retained().is_empty());
}

#[test]
fn completion_keeps_owners() {
    for declared in [4, 3] {
        Account::new().scope(|mut ledger| {
            let pool = pool::Pool::try_new(1, 8).expect("one retained input slot");
            let source = pool
                .try_copy(b"abc")
                .expect("input fits")
                .expect("vacant slot");
            let pointer = source.as_ref().as_ptr();
            let mut storage = MaybeUninit::uninit();
            let (mut body, finished) = common::start::<Segmented, _>(
                &mut storage,
                common::retained(declared).expect("unfinished body fixture"),
                &ledger,
            );
            let mut trace = Trace {
                changes: Vec::with_capacity(2),
            };
            assert!(
                Body::<'_, Segmented>::append(
                    &mut body.reborrow(),
                    &mut ledger,
                    &mut trace,
                    segments::raw::Data::new(Shared::<resident::State<'_>>::from(source.into_shared())),
                    LIMITS,
                    LIMITS,
                )
                .is_ok()
            );
            assert_eq!(ledger.retained(), CREDIT);
            assert_eq!(pool.available(), 0);
            // SAFETY: the union retains both complete layouts at this same base.
            let (result, allocations) = Tracker::count(|| unsafe {
                Body::<'_, Segmented>::into_body_at(body, finished.cast())
            });
            assert_eq!(allocations, 0);
            assert_eq!(pool.available(), 0);
            let kind = match result {
                Ok(body) => {
                    assert_eq!(declared, 3);
                    let owner = Body::<'_, Segmented, (), (), Buffered>::admit_at(
                        body,
                        &mut ledger,
                        &mut trace,
                    );
                    let source_slot = core::ptr::from_ref(&*owner).cast::<()>();
                    let source = body::flow::raw::complete::<Segmented, (), ()>(owner)
                        .ok()
                        .expect("segmented projection");
                    assert_eq!(core::ptr::from_ref(&*source).cast::<()>(), source_slot);
                    assert_eq!(
                        source
                            .as_ref()
                            .and_then(|source| source.contiguous())
                            .map(<[u8]>::as_ptr),
                        Some(pointer)
                    );
                    assert!(ledger.retained().is_empty());
                    assert_eq!(pool.available(), 0);
                    drop(source);
                    credit::Disposition::Admitted
                }
                Err(rejected) => {
                    let (body, error) = rejected.into_parts();
                    assert_eq!(declared, 4);
                    assert_eq!(body.get().len(), 3);
                    assert_eq!(
                        error,
                        body::Error::LengthMismatch {
                            actual: 3,
                            declared: 4
                        }
                    );
                    assert_eq!(ledger.retained(), CREDIT);
                    assert_eq!(trace.changes.len(), 1);
                    assert!(
                        Body::release(body)
                            .try_abandon(&mut ledger, &mut trace)
                            .is_ok()
                    );
                    credit::Disposition::Discarded
                }
            };
            assert_eq!(pool.available(), 1);
            assert!(ledger.retained().is_empty());
            assert!(
                trace.changes
                    == [
                        credit::Mutation::Reserved(CREDIT),
                        credit::Mutation::Released {
                            credit: CREDIT,
                            disposition: kind
                        },
                    ]
            );
        });
    }
}
