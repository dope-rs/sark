pub mod common;

use std::{ops::ControlFlow, ptr};

use common::schedule::{Rows, turns::Blocked};
use dope_test::alloc::Tracker;
use o3::depot::{
    arena::slab::key::{Generation, Handle, Parts},
    array::Index,
    capacity::Count,
    map::{self, keyed::exact::Refusal},
};
use sark_core::manifold::schedule::{self, Activation, Insert, Records, Runtime};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn rejects_spent_identity() {
    use dope_fiber::task::storage::fixed::schedule::queue;
    use sark_core::route::Reject;

    let error = queue::Error::<()>::IdentityExhausted;
    assert!(matches!(Reject::from(error), Reject::Unavailable));
}

#[test]
fn vacancy_admission() {
    let mut run = Runtime::<_, Box<usize>, Blocked, { schedule::LANES }, Count>::try_bounded(
        map::Plan::fixed::<4>(),
        Count::new(1),
    )
    .expect("bounded runtime fixture");
    let [stored, full, outside] = [0, 1, 4].map(Rows::key);
    assert!(run.try_vacant(outside).is_err());
    assert!(run.try_vacant(stored).is_ok());
    assert!(!run.contains(stored));
    assert_eq!(run.len(), 0);

    let value = Box::new(7);
    let measure = Tracker::begin();
    run.try_vacant(stored).expect("vacant owner").insert(value);
    let usage = measure.finish();
    assert_eq!((usage.allocations, usage.allocated_bytes), (0, 0));
    assert_eq!(run.get(stored).map(|value| **value), Some(7));
    assert_eq!(
        run.try_vacant(stored).err(),
        Some(Insert::Physical(Refusal::Held {
            key: stored,
            stored
        })),
    );

    let version = Generation::MIN.checked_add(1).expect("next generation");
    let conflict = Handle::from_parts(Parts::new(0, version));
    for (key, original, expected) in [
        (
            full,
            11,
            Insert::Full {
                stream: full,
                used: 1,
                limit: 1,
            },
        ),
        (
            conflict,
            13,
            Insert::Physical(Refusal::Held {
                key: conflict,
                stored,
            }),
        ),
        (
            outside,
            17,
            Insert::Physical(Refusal::Outside {
                key: outside,
                index: 4,
                limit: 4,
            }),
        ),
    ] {
        let value = Box::new(original);
        let address = ptr::from_ref(&*value);
        let measure = Tracker::begin();
        let result = Rows::try_insert(&mut run, key, value, Activation::control(None));
        let usage = measure.finish();
        assert_eq!((usage.allocations, usage.allocated_bytes), (0, 0));
        let (failure, returned) = result.err().expect("rejected insertion");
        assert_eq!(failure, expected);
        assert_eq!((ptr::from_ref(&*returned), *returned), (address, original));
    }
    assert_eq!(run.get(stored).map(|value| **value), Some(7));
}

#[test]
fn moves_wait_lane() {
    let mut run = Rows::try_runtime::<usize, 1>().expect("one row");
    let stream = Rows::key(0);
    let wait = Activation::control(Some(Blocked::Connection));
    Rows::try_insert(&mut run, stream, 7, wait).expect("waiting stream");

    let blocked = Activation::control(Some(Blocked::Stream));
    run.entry(stream)
        .expect("resident stream")
        .activate(blocked);

    assert_eq!(run.wake(schedule::Wake::Connection), 0);
    assert_eq!(run.wake(schedule::Wake::Stream(stream)), 1);

    run.entry(stream).expect("woken stream").discard();
    let version = Generation::MIN.checked_add(1).expect("next generation");
    let next = Handle::from_parts(Parts::new(0, version));
    Rows::try_insert(&mut run, next, 8, blocked).expect("reused slot");
    assert_eq!(run.wake(schedule::Wake::Stream(stream)), 0);
    assert_eq!(run.wake(schedule::Wake::Stream(next)), 1);
}

#[test]
fn insertion_schedules_data() {
    let mut run = Rows::try_runtime::<usize, 1>().expect("one row");
    let stream = Rows::key(0);
    let measure = Tracker::begin();
    Rows::try_insert(&mut run, stream, 7, Activation::data(None)).expect("data row");
    assert_eq!(measure.finish().allocations, 0);
    assert!(run.has_runnable());
    let row = run.entry(stream).expect("resident stream");
    assert_eq!(row.into_inner().remove(), 7);
    assert!(!run.has_runnable());
}

#[test]
fn counts_work_lanes() {
    let run = Runtime::<_, usize, Blocked, 9>::try_bounded(map::Plan::fixed::<2>(), ())
        .expect("two resident rows");
    let mut run = run.try_lanes::<u32>(Count::new(1)).expect("queue storage");
    let key = Rows::key(0);
    run.try_vacant(key).expect("vacant owner").insert(7);
    assert!(!run.has_runnable());
    assert!(!run.has_work());
    for lane in Index::<9>::iter() {
        run.entry(key)
            .expect("resident row")
            .into_inner()
            .move_to_back(lane);
        assert_eq!(run.has_work(), lane.index() < schedule::LANES);
    }
    let (row, owner) = run.pair_select(key).expect("occupied key");
    assert!(matches!(row, ControlFlow::Break((_, false))));
    owner.lane().vacant().expect("free slot").append(13);
    let (row, other) = run.pair_select(Rows::key(1)).expect("valid key");
    assert!(other.lane().is_empty());
    row.continue_value().expect("last vacant row").insert(9);
    let (row, owner) = run.pair_select(key).expect("valid key");
    let (row, full) = row.break_value().expect("occupied row");
    assert_eq!(owner.lane().pop_front(), Some(13));
    assert!(full);
    assert_eq!(row.into_inner().remove(), 7);
}

#[test]
fn scans_idle_rows() {
    let mut run = Rows::try_runtime::<usize, 4>().expect("sparse table");
    for index in [0, 2] {
        run.try_vacant(Rows::key(index))
            .expect("vacant row")
            .insert(index as usize);
    }
    let mut indices = 0..run.capacity();
    let first = run.scan(&mut indices).expect("first idle row");
    assert_eq!(first.into_inner().remove(), 0);
    assert_eq!(
        run.scan(&mut indices).expect("remaining row").key(),
        Rows::key(2)
    );
    assert!(run.scan(&mut indices).is_none());
    assert_eq!(run.len(), 1);
}

#[test]
fn selects_capped_row() -> Result<(), &'static str> {
    let mut zero = Records::<_, (), 2, Count>::try_new(map::Plan::fixed::<1>(), Count::EMPTY)
        .expect("one physical row");
    let mut rows = Records::<_, usize, 2, Count>::try_new(map::Plan::fixed::<2>(), Count::new(1))
        .expect("one admitted row");
    let [key, full, outside] = [0, 1, 2].map(Rows::key);
    let Ok(map::Entry::Vacant(slot)) = rows.entry(key) else {
        return Err("initial admission");
    };
    slot.insert(7);
    let Ok(map::Entry::Occupied(mut row)) = rows.entry(key) else {
        return Err("resident at quota");
    };
    assert_eq!(*row.get_mut(), 7);
    for (failure, stream, limit) in [
        (zero.try_vacant(key).err(), key, 0),
        (rows.entry(full).err(), full, 1),
    ] {
        assert_eq!(
            failure,
            Some(Insert::Full {
                stream,
                used: limit,
                limit
            })
        );
    }
    for (failure, key, limit) in [
        (zero.try_vacant(full).err(), full, 1),
        (rows.entry(outside).err(), outside, 2),
    ] {
        let refusal = Refusal::Outside {
            key,
            index: limit,
            limit,
        };
        assert_eq!(failure, Some(Insert::Physical(refusal)));
    }
    Ok(())
}
