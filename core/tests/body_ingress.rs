pub mod common;

use std::{cell::Cell, mem::ManuallyDrop, num::NonZero};
use dope_test::alloc::Tracker;
use o3::buffer::{resident, segments::{self, Shape}};
use sark_core::{
    body::{
        self, Build as _, Push as _,
        admit::{Length, Plan, Retention},
        buffered, credit,
        credit::raw::{Account, Ledger},
        flow::Construction,
        stream::{Drive, Push, Stream},
    },
    manifold::stream::Boundary,
};
use crate::common::{CREDIT, LIMITS, ready::{self, Invalid, Ready}, trace::Trace};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

fn discarded(trace: &Trace, amounts: &[credit::Amount], total: credit::Amount) {
    assert_eq!(trace.changes.len(), amounts.len() + 1);
    for (change, amount) in trace.changes.iter().zip(amounts) {
        assert!(*change == credit::Mutation::Reserved(*amount));
    }
    assert!(
        trace.changes.last() == Some(&credit::Mutation::Released {
            credit: total, disposition: credit::Disposition::Discarded,
        })
    );
}

fn admit<'d, O: credit::Origin>(
    body: Stream<Construction<'d, Ready<'d>>>,
    ledger: &mut Ledger<'_, O>,
) -> Vec<resident::Shared<'d>> {
    let mut body = ManuallyDrop::new(body);
    let loan = unsafe { ledger.bind_mut(&mut *body) };
    let Drive::Ready(ready) = Stream::try_step(
        loan, ledger, &mut credit::Disabled, NonZero::<usize>::MIN,
    ) else {
        panic!("finished builder returns its ready owner");
    };
    let Ok(ready) = Stream::try_admit(ready, ledger, credit::Disabled) else {
        panic!("admitted ready body");
    };
    let output = Stream::into_output(unsafe { ready.into_slot() });
    assert!(ledger.retained().is_empty());
    output
}

#[test]
fn failure_keeps_credit() {
    Account::new().scope(|mut ledger| {
        let open = common::retained(6).expect("unfinished body fixture");
        let mut body = buffered::State::start(open, &ledger);
        let mut trace = Trace { changes: Vec::with_capacity(3) };
        let first = b"one".as_slice();
        let second = b"two".as_slice();
        let (accepted, allocs) = Tracker::count(|| body.try_push(
            &mut ledger, &mut trace, Shape::from(resident::Shared::from(first)), LIMITS, LIMITS,
        ));
        assert_eq!(allocs, 0);
        assert!(matches!(accepted, buffered::Push::Accepted));
        let rejected = Tracker::fail_after(0, || body.try_push(
            &mut ledger, &mut trace, Shape::from(resident::Shared::from(second)), LIMITS, LIMITS,
        ));
        let buffered::Push::Rejected {
            input,
            error: buffered::Error::Retain(segments::assembly::Error::Metadata(_)),
        } = rejected else {
            panic!("second owner needs segment metadata");
        };
        assert_eq!(input.contiguous().map(<[u8]>::as_ptr), Some(second.as_ptr()));
        assert_eq!(ledger.retained(), CREDIT);
        assert!(trace.changes == [credit::Mutation::Reserved(CREDIT)]);
        assert!(matches!(
            body.try_push(&mut ledger, &mut trace, input, LIMITS, LIMITS),
            buffered::Push::Accepted
        ));
        let total = ledger.retained();
        assert_eq!(total.bytes(), 6);
        assert_eq!(total.chunks().into_raw(), 2);
        let completed = body.try_finish(&mut ledger, &mut trace).expect("exact retained input");
        assert!(completed.into_source().segments().map(<[u8]>::as_ptr)
            .eq([first.as_ptr(), second.as_ptr()]));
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
        let open = common::retained(3).expect("unfinished body fixture");
        let mut body = buffered::State::start(open, &ledger);
        let mut trace = Trace::default();
        assert!(matches!(common::seed(&mut body, &mut ledger, &mut trace), buffered::Push::Accepted));
        body.abandon(&mut trace);
        assert_eq!(ledger.retained(), CREDIT);
        discarded(&trace, &[CREDIT], CREDIT);
    });
    assert_eq!(account.retained(), CREDIT);
    account = Account::new();
    assert!(account.retained().is_empty());
}

#[test]
fn admit_returns_owner() {
    Account::new().scope(|mut ledger| {
        let valid = Cell::new(true);
        let open = common::retained(3).expect("unfinished body fixture");
        let mut body = Stream::new(open, Construction::new(Ready::new(Ok(()), &valid)));
        let mut loan = unsafe { ledger.bind_mut(&mut body) };
        assert!(matches!(
            Stream::try_push(
                &mut loan, &mut ledger, &mut credit::Disabled,
                Shape::from(resident::Shared::from(ready::BYTES)), LIMITS, LIMITS,
            ),
            Push::Accepted
        ));
        body.try_end().expect("exact input");
        assert_eq!(admit(body, &mut ledger).len(), 1);
        assert!(valid.get());
    });
}

#[test]
fn keeps_push_failure() {
    Account::new().scope(|mut ledger| {
        let valid = Cell::new(true);
        let open = common::retained(3).expect("unfinished body fixture");
        let mut body = ManuallyDrop::new(Stream::new(
            open, Construction::new(Ready::new(Err(Invalid), &valid)),
        ));
        let mut trace = Trace::default();
        let mut loan = unsafe { ledger.bind_mut(&mut *body) };
        assert!(matches!(
            Stream::try_push(
                &mut loan, &mut ledger, &mut trace,
                Shape::from(resident::Shared::from(ready::BYTES)), LIMITS, LIMITS,
            ),
            Push::Rejected(Invalid)
        ));
        assert_eq!(ledger.retained(), CREDIT);
        assert!(trace.changes == [credit::Mutation::Reserved(CREDIT)]);
        assert!(Stream::abandon(unsafe { loan.into_slot() }, &mut ledger, &mut trace).is_ok());
        assert!(ledger.retained().is_empty());
        discarded(&trace, &[CREDIT], CREDIT);
        assert!(valid.get());
    });
}

#[test]
fn buffered_owner_moves() {
    Account::new().scope(|mut ledger| {
        let valid = Cell::new(true);
        let source = resident::Shared::from(ready::BYTES);
        let pointer = source.as_ref().as_ptr();
        let buffer = common::retain(
            common::retained(3).expect("unfinished body fixture"), source, &mut ledger,
        );
        assert_eq!(ledger.retained(), CREDIT);
        let (state, storage) = unsafe { ledger.store(buffer) }.into_parts();
        let mut stream = Stream::from_parts(state, Construction::new(Ready::new(Ok(()), &valid)));
        stream.try_seed(storage, Boundary::End).expect("retained input seeds once");
        assert_eq!(ledger.retained(), CREDIT);
        let mut stream = ManuallyDrop::new(stream);
        let (step, allocs) = Tracker::count(|| Stream::try_step(
            unsafe { ledger.bind_mut(&mut *stream) },
            &mut ledger, &mut credit::Disabled, NonZero::<usize>::MIN,
        ));
        assert_eq!(allocs, 0);
        let Drive::Ready(ready) = step else { panic!("completion retains a ready owner"); };
        assert_eq!(ledger.retained(), CREDIT);
        let Ok(ready) = Stream::try_admit(ready, &mut ledger, credit::Disabled) else {
            panic!("the issuing ledger admits retained output");
        };
        let segments = Stream::into_output(unsafe { ready.into_slot() });
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].as_ref().as_ptr(), pointer);
        assert!(ledger.retained().is_empty());
        assert!(valid.get());
    });
}

#[test]
fn adopts_finished_once() {
    Account::new().scope(|mut ledger| {
        let valid = Cell::new(true);
        let plan = Plan::new(Retention::Discarded, 16, Length::Known(3));
        let done = plan.try_admit(16, 3).expect("finished body fixture");
        let buffer = buffered::State::<Shape<resident::Shared<'_>>, _>::ended(done, &ledger);
        let (state, storage) = unsafe { ledger.store(buffer) }.into_parts();
        let mut stream = Stream::from_parts(state, Construction::new(Ready::new(Ok(()), &valid)));
        stream.try_seed(storage, Boundary::End).expect("adopt the existing end");
        assert_eq!(stream.try_end(), Err(body::Error::InputFinished));
        assert!(admit(stream, &mut ledger).is_empty());
        assert!(valid.get());
    });
}

#[test]
fn keeps_build_failure() {
    Account::new().scope(|mut ledger| {
        let valid = Cell::new(true);
        let buffer = common::retain(
            common::retained(3).expect("unfinished body fixture"),
            resident::Shared::from(ready::BYTES), &mut ledger,
        );
        let (state, storage) = unsafe { ledger.store(buffer) }.into_parts();
        let mut stream = ManuallyDrop::new(Stream::from_parts(
            state, Construction::new(Ready::new(Err(Invalid), &valid)),
        ));
        assert!(matches!(
            stream.try_seed(storage, Boundary::More),
            Err(buffered::Transition::Build(Invalid))
        ));
        assert_eq!(ledger.retained(), CREDIT);
        let loan = unsafe { ledger.bind_mut(&mut *stream) };
        assert!(Stream::abandon(
            unsafe { loan.into_slot() }, &mut ledger, credit::Disabled,
        ).is_ok());
        assert!(ledger.retained().is_empty());
        assert!(valid.get());
    });
}

#[test]
fn completion_keeps_owners() {
    use o3::buffer::pool;
    for declared in [4, 3] {
        Account::new().scope(|mut ledger| {
            let open = common::retained(declared).expect("unfinished body fixture");
            let pool = pool::Pool::try_new(1, 8).expect("one retained input slot");
            let source = pool.try_copy(ready::BYTES).expect("input fits").expect("vacant slot");
            let pointer = source.as_ref().as_ptr();
            let mut buffer = buffered::State::start(open, &ledger);
            let mut trace = Trace { changes: Vec::with_capacity(2) };
            assert!(matches!(buffer.try_push(
                &mut ledger, &mut trace,
                Shape::from(resident::Shared::from(source.into_shared())), LIMITS, LIMITS,
            ), buffered::Push::Accepted));
            assert_eq!(ledger.retained(), CREDIT);
            assert_eq!(pool.available(), 0);
            let (result, allocs) = Tracker::count(|| buffer.try_finish(&mut ledger, &mut trace));
            assert_eq!(allocs, 0);
            assert_eq!(pool.available(), 0);
            let kind = match result {
                Ok(body) => {
                    assert_eq!(declared, 3);
                    let source = body.into_source();
                    assert_eq!(source.contiguous().map(<[u8]>::as_ptr), Some(pointer));
                    assert!(ledger.retained().is_empty());
                    drop(source);
                    credit::Disposition::Admitted
                }
                Err(rejected) => {
                    assert_eq!(trace.changes.len(), 1);
                    assert_eq!(ledger.retained(), CREDIT);
                    let buffered::Rejected::Admission { state, error } = &rejected else {
                        panic!("complete source retains the exact admission failure");
                    };
                    assert_eq!(declared, 4);
                    assert_eq!(state.len(), 3);
                    assert_eq!(*error, body::Error::LengthMismatch { actual: 3, declared: 4 });
                    let released = rejected.try_release(&mut ledger, &mut trace);
                    assert!(released.is_ok(), "original ledger releases input credit");
                    assert_eq!(pool.available(), 0);
                    drop(released);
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
