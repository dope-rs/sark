pub mod common;

use core::convert::Infallible;
use std::{cell::Cell, mem::{self, ManuallyDrop}, num::NonZero};
use o3::buffer::{pool, resident, segments::Shape};
use sark_core::{
    body::{
        Build as _, buffered, credit, credit::raw::Account,
        flow::Construction, stream::{Drive, Stream},
    },
    manifold::stream::Boundary,
};
use common::{CREDIT, LIMITS, ready::Ready, trace::{Released, Trace}};

#[test]
fn constructs_by_policy() {
    use credit::Evidence as _;
    let disabled = credit::Disabled::new();
    let amount = credit::Disabled::credit(CREDIT.bytes(), CREDIT.chunks());
    assert!(amount.is_empty());
    assert!(<Infallible as credit::Mode>::head().is_none());
    assert_eq!(mem::size_of_val(&disabled), 0);
    let mut trace = Trace::default();
    trace.head();
    trace.reserved(credit::Amount::default());
    trace.build_ready();
    assert!(trace.changes == [credit::Mutation::Head, credit::Mutation::BuildReady]);
}

#[test]
fn release_follows_drop() {
    for phase in 0..3 {
        Account::new().scope(|mut ledger| {
            let valid = Cell::new(true);
            let pool = pool::Pool::try_new(1, 8).expect("one input slot");
            let source = pool.try_copy(b"abc").expect("input fits").expect("vacant slot");
            let open = common::retained(3).expect("admitted body");
            let mut body = buffered::State::start(open, &ledger);
            assert!(matches!(body.try_push(
                &mut ledger, credit::Disabled,
                Shape::from(resident::Shared::from(source.into_shared())), LIMITS, LIMITS,
            ), buffered::Push::Accepted));
            let mut slots = None;
            let mut event = Released(|| slots = Some(pool.available()));
            let released = if phase == 0 {
                body.discard(&mut ledger, &mut event)
            } else {
                let (state, storage) = unsafe { ledger.store(body) }.into_parts();
                let mut body = ManuallyDrop::new(Stream::from_parts(
                    state, Construction::new(Ready::new(Ok(()), &valid)),
                ));
                body.try_seed(storage, Boundary::End).expect("buffered input transfers");
                if phase == 2 {
                    let loan = unsafe { ledger.bind_mut(&mut *body) };
                    assert!(matches!(
                        Stream::try_step(
                            loan, &mut ledger, &mut credit::Disabled, NonZero::<usize>::MIN,
                        ),
                        Drive::Ready(_)
                    ));
                }
                let loan = unsafe { ledger.bind_mut(&mut *body) };
                Stream::into_release(unsafe { loan.into_slot() }).try_discard(&mut ledger, &mut event)
            };
            assert!(matches!(released, credit::Discard::Applied));
            assert_eq!(slots, Some(1));
            assert!(ledger.retained().is_empty());
        });
    }
}
