use std::ptr;

use crate::common::schedule::{Rows, turns::Blocked};
use dope_test::{alloc::Tracker, setup::Clock};
use o3::depot::{
    arena::slab::key::{Generation, Handle, Parts},
    array::Index,
    capacity::Count,
    index::{Domain, bitmap::Fill, set},
    map::{self, keyed::exact::Refusal},
    queue::indexed::lanes::Issuer,
};
use sark_core::manifold::schedule::{self, Activation, Insert, Records, Runtime, seat::Seats};

#[test]
fn vacancy_admission() {
    let mut run =
        Records::<_, Box<usize>, 2, Count>::try_new(map::Plan::fixed::<4>(), Count::new(1))
            .expect("bounded records");
    let [stored, full, outside] = [0, 1, 4].map(Rows::key);
    assert!(run.entry(outside).is_err());
    assert!(matches!(run.entry(stored), Ok(map::Entry::Vacant(_))));
    assert!(!run.contains(stored));
    assert_eq!(run.len(), 0);

    let value = Box::new(7);
    let measure = Tracker::begin();
    let Ok(map::Entry::Vacant(slot)) = run.entry(stored) else {
        unreachable!("vacant")
    };
    slot.insert(value);
    let usage = measure.finish();
    assert_eq!((usage.allocations, usage.allocated_bytes), (0, 0));
    let Ok(map::Entry::Occupied(mut row)) = run.entry(stored) else {
        unreachable!("occupied")
    };
    assert_eq!(**row.get_mut(), 7);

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
        let result = run.entry(key).map_err(|failure| (failure, value));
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
    let mut run = Runtime::<_, usize, Blocked, 9>::try_new(map::Plan::fixed::<2>())
        .expect("two resident rows");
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
}

#[test]
fn expiry_reuse() {
    Clock::run(|scope| {
        let now = scope.now();
        let plan = map::Plan::fixed::<2>();
        let marks =
            set::State::<()>::try_new(Domain::from(plan.capacity()), [Fill::Empty]).expect("marks");
        let issuer = Issuer::try_new(plan, &marks).expect("same extent");
        let cold =
            Seats::<_, usize, Blocked, { schedule::LANES }, _>::try_new(issuer).expect("lease");
        let one = Count::new(1);
        let (cold, _) = Tracker::fail_after(0, || cold.try_pair::<u32, u32>(one, one))
            .err()
            .expect("side allocation refused");
        let mut seats = cold.try_pair::<u32, u32>(one, one).ok().expect("retry");
        let key = Rows::key(0);
        let next = Handle::from_parts(Parts::new(0, Generation::MIN.checked_add(1).expect("next")));
        let measure = Tracker::begin();
        assert!(matches!(seats.select(key), Ok((map::Entry::Vacant(_), _))));
        assert!(seats.rows().is_empty() && seats.deadline().is_none());
        let (map::Entry::Vacant(first), _) = seats.select(key).expect("new") else {
            unreachable!("first")
        };
        let _ = first.insert(7, Some(now.into()));
        let (map::Entry::Occupied((_, false)), mut owner) = seats.select(key).expect("one") else {
            unreachable!("occupied")
        };
        owner.first().vacant().expect("free slot").append(13);
        let (map::Entry::Vacant(second), mut other) = seats.select(Rows::key(1)).expect("next")
        else {
            unreachable!("second")
        };
        assert!(other.first().is_empty());
        second
            .insert(9, Some(now.into()))
            .activate(Activation::data(None));
        assert!(matches!(
            seats.select(key),
            Ok((map::Entry::Occupied((_, true)), _))
        ));
        assert!(seats.due(now).is_some());
        let (mut row, mut owner) = seats.due(now).expect("pending").remove();
        assert_eq!(
            (row.key(), *row.get_mut(), owner.first().pop_front()),
            (key, 7, Some(13))
        );
        *row.get_mut() = 11;
        assert!(matches!(seats.select(next), Err(Refusal::Held { stored, .. }) if stored == key));
        let mut round = seats.round();
        let (mut turn, _) = round.next_entry().expect("other");
        assert_eq!(turn.work().1, Rows::key(1));
        turn.complete();
        assert_eq!(round.finish().completed, 1);
        assert!(seats.deadline().is_none());
        let (row, _) = seats.entry(key).expect("retained status");
        row.disarm().discard();
        let (map::Entry::Vacant(fresh), _) = seats.select(next).expect("reuse") else {
            unreachable!("fresh")
        };
        fresh.insert(17, Some(now.into())).disarm().discard();
        assert!(seats.entry(key).is_none());
        assert!(seats.rows().is_empty() && seats.due(now).is_none());
        assert_eq!(measure.finish().allocations, 0);
    });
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
fn zero_quota() {
    let mut zero = Records::<_, (), 2, Count>::try_new(map::Plan::fixed::<1>(), Count::EMPTY)
        .expect("one physical row");
    let [stream, key] = [0, 1].map(Rows::key);
    assert_eq!(
        zero.entry(stream).err(),
        Some(Insert::Full {
            stream,
            used: 0,
            limit: 0
        })
    );
    assert_eq!(
        zero.entry(key).err(),
        Some(Insert::Physical(Refusal::Outside {
            key,
            index: 1,
            limit: 1
        }))
    );
}
