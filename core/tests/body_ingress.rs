pub mod common;

use std::{mem::MaybeUninit, num::NonZero, task::Poll};
use dope_test::alloc::Tracker;
use o3::buffer::{pool, resident, segments::{self, Source}};
use sark_core::body::{self, Receiving, Segmented, admit::Finished, credit, credit::raw::Account};
use common::{CREDIT, LIMITS, trace::Trace};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn failure_keeps_credit() {
    Account::new().scope(|mut ledger| {
        let mut storage = MaybeUninit::uninit();
        let (mut body, finished) = common::start::<Segmented, _>(
            &mut storage, common::retained(6).expect("unfinished body fixture"), &ledger,
        );
        let mut trace = Trace { changes: Vec::with_capacity(3) };
        let first = b"one".as_slice();
        let second = b"two".as_slice();
        let (accepted, allocations) = Tracker::count(|| Receiving::<Segmented>::append(
            &mut body.reborrow(), &mut ledger, &mut trace,
            Source::from(resident::Shared::from(first)), LIMITS, LIMITS,
        ));
        assert_eq!(allocations, 0);
        assert!(accepted.is_ok());
        let rejected = Tracker::fail_after(0, || Receiving::<Segmented>::append(
            &mut body.reborrow(), &mut ledger, &mut trace,
            Source::from(resident::Shared::from(second)), LIMITS, LIMITS,
        ));
        assert!(matches!(&rejected, Err(body::PushError::Codec(_))));
        if let Err(body::PushError::Codec(rejected)) = rejected {
            let (input, error) = rejected.into_parts();
            assert!(matches!(error, segments::assembly::Error::Metadata(_)));
            assert_eq!(input.contiguous().map(<[u8]>::as_ptr), Some(second.as_ptr()));
            assert_eq!(body.get().len(), 3);
            assert_eq!(ledger.retained(), CREDIT);
            assert!(trace.changes == [credit::Mutation::Reserved(CREDIT)]);
            assert!(Receiving::<Segmented>::append(
                &mut body.reborrow(), &mut ledger, &mut trace, input, LIMITS, LIMITS,
            ).is_ok());
        }
        let total = ledger.retained();
        assert_eq!(total.bytes(), 6);
        assert_eq!(total.chunks().into_raw(), 2);
        // SAFETY: both phases occupy the full root issued by common::start.
        let mut body = unsafe { Receiving::<Segmented>::close_at(body, finished) }
            .map_err(|failure| failure.into_parts().1).expect("exact retained input");
        assert!(matches!(Receiving::<Segmented, Finished>::step_finished(
            body.reborrow(), &mut ledger, &mut trace, NonZero::<usize>::MIN,
        ), Poll::Ready(Ok(()))));
        let (source, released) = Receiving::finish(body, ());
        released.admit(&mut ledger, &mut trace);
        assert!(source.segments().map(<[u8]>::as_ptr).eq([first.as_ptr(), second.as_ptr()]));
        assert!(ledger.retained().is_empty());
        assert!(trace.changes == [
            credit::Mutation::Reserved(CREDIT), credit::Mutation::Reserved(CREDIT),
            credit::Mutation::Released { credit: total, disposition: credit::Disposition::Admitted },
        ]);
    });
}

#[test]
fn abandon_then_reset() {
    let mut account = Account::new();
    account.scope(|mut ledger| {
        let mut storage = MaybeUninit::uninit();
        let (mut body, _) = common::start::<Segmented, _>(
            &mut storage, common::retained(3).expect("unfinished body fixture"), &ledger,
        );
        let mut trace = Trace::default();
        assert!(common::seed(&mut body, &mut ledger, &mut trace).is_ok());
        Receiving::release(body).discard(&mut trace);
        assert_eq!(ledger.retained(), CREDIT);
        assert!(trace.changes == [
            credit::Mutation::Reserved(CREDIT),
            credit::Mutation::Released { credit: CREDIT, disposition: credit::Disposition::Discarded },
        ]);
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
            let source = pool.try_copy(b"abc").expect("input fits").expect("vacant slot");
            let pointer = source.as_ref().as_ptr();
            let mut storage = MaybeUninit::uninit();
            let (mut body, finished) = common::start::<Segmented, _>(
                &mut storage, common::retained(declared).expect("unfinished body fixture"), &ledger,
            );
            let mut trace = Trace { changes: Vec::with_capacity(2) };
            assert!(Receiving::<Segmented>::append(
                &mut body.reborrow(), &mut ledger, &mut trace,
                Source::from(resident::Shared::from(source.into_shared())), LIMITS, LIMITS,
            ).is_ok());
            assert_eq!(ledger.retained(), CREDIT);
            assert_eq!(pool.available(), 0);
            // SAFETY: the union retains both complete layouts at this same base.
            let (result, allocations) = Tracker::count(|| unsafe {
                Receiving::<Segmented>::close_at(body, finished)
            });
            assert_eq!(allocations, 0);
            assert_eq!(pool.available(), 0);
            let kind = match result {
                Ok(mut body) => {
                    assert_eq!(declared, 3);
                    assert!(matches!(Receiving::<Segmented, Finished>::step_finished(
                        body.reborrow(), &mut ledger, &mut trace, NonZero::<usize>::MIN,
                    ), Poll::Ready(Ok(()))));
                    let (source, released) = Receiving::finish(body, ());
                    released.admit(&mut ledger, &mut trace);
                    assert_eq!(source.contiguous().map(<[u8]>::as_ptr), Some(pointer));
                    assert!(ledger.retained().is_empty());
                    assert_eq!(pool.available(), 0);
                    drop(source);
                    credit::Disposition::Admitted
                }
                Err(rejected) => {
                    let (body, error) = rejected.into_parts();
                    assert_eq!(declared, 4);
                    assert_eq!(body.get().len(), 3);
                    assert_eq!(error, body::Error::LengthMismatch { actual: 3, declared: 4 });
                    assert_eq!(ledger.retained(), CREDIT);
                    assert_eq!(trace.changes.len(), 1);
                    assert!(Receiving::release(body).try_abandon(&mut ledger, &mut trace).is_ok());
                    credit::Disposition::Discarded
                }
            };
            assert_eq!(pool.available(), 1);
            assert!(ledger.retained().is_empty());
            assert!(trace.changes == [
                credit::Mutation::Reserved(CREDIT),
                credit::Mutation::Released { credit: CREDIT, disposition: kind },
            ]);
        });
    }
}
