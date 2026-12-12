pub mod common;

use std::ptr;

use common::schedule::{
    turns::Blocked,
    vacant::{Bounded as _, Handle as _, TryInsert as _},
};
use dope_test::alloc::Tracker;
use o3::depot::{
    arena::slab::key::{Generation, Handle, Parts},
    array::Index,
    capacity::Count,
    map,
};
use sark_core::manifold::schedule::{self, Activation, Runtime};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn rejects_spent_identity() {
    use dope_core::executor::task::storage::fixed::schedule::queue;
    use sark_core::{manifold::task, route::Reject};

    let error = task::Error::Admission(queue::Error::<()>::IdentityExhausted);
    assert!(matches!(Reject::from(error), Reject::Unavailable));
}

#[test]
fn vacancy_admission() -> Result<(), &'static str> {
    let mut run =
        Runtime::<Handle, Box<usize>, Blocked>::try_new().expect("bounded runtime fixture");
    let [stored, full, outside] = [0, 1, 4].map(Handle::key);
    assert!(run.try_vacant(outside).is_err());
    assert!(run.try_vacant(stored).is_ok());
    assert!(!run.contains(stored));
    assert_eq!(run.len(), 0);

    let value = Box::new(7);
    Tracker::no_alloc(|| {
        run.try_vacant(stored).expect("vacant owner").insert(value);
    });
    assert_eq!(run.get(stored).map(|value| **value), Some(7));
    assert_eq!(
        run.try_vacant(stored).err(),
        Some(schedule::Insert::Occupied {
            stream: stored,
            stored,
            value: ()
        }),
    );

    let version = Generation::MIN.checked_add(1).expect("next generation");
    let conflict = Handle::from_parts(Parts::new(0, version));
    for (key, original) in [(full, 11), (conflict, 13), (outside, 17)] {
        let value = Box::new(original);
        let address = ptr::from_ref(&*value);
        let Err(failure) = Tracker::no_alloc(|| run.try_insert(key, value, Activation::control(None)))
        else {
            return Err("rejected insertion");
        };
        let returned = match failure {
            schedule::Insert::Full {
                stream,
                value,
                used: 1,
                limit: 1,
            } if key == full && stream == key => Some(value),
            schedule::Insert::Occupied {
                stream,
                stored: resident,
                value,
            } if key == conflict && stream == key && resident == stored => Some(value),
            schedule::Insert::Excluded {
                stream,
                value,
                index: 4,
                capacity: 4,
            } if key == outside && stream == key => Some(value),
            _ => None,
        }
        .expect("exact admission failure");
        assert_eq!((ptr::from_ref(&*returned), *returned), (address, original));
    }
    assert_eq!(run.get(stored).map(|value| **value), Some(7));
    Ok(())
}

#[test]
fn moves_wait_lane() {
    let mut run = Runtime::<Handle, usize, Blocked>::try_new().expect("bounded runtime fixture");
    let stream = Handle::key(0);
    (run.try_insert(stream, 7, Activation::control(Some(Blocked::Connection))))
        .as_ref()
        .expect("test operation must succeed");

    run.entry(stream)
        .expect("resident stream")
        .activate(Activation::control(Some(Blocked::Stream)));

    assert_eq!(run.wake(schedule::Wake::Connection), 0);
    assert_eq!(run.wake(schedule::Wake::Stream(stream)), 1);
}

#[test]
fn insertion_schedules_data() {
    let mut run = Runtime::<Handle, usize, Blocked>::try_new().expect("bounded runtime fixture");
    let stream = Handle::key(0);
    let (result, allocs) = Tracker::count(|| run.try_insert(stream, 7, Activation::data(None)));
    (result).as_ref().expect("test operation must succeed");
    assert_eq!(allocs, 0);
    assert!(run.has_runnable());
    assert_eq!(run.remove(stream), Some(7));
    assert!(!run.has_runnable());
}

#[test]
fn counts_work_lanes() {
    let mut run = Runtime::<Handle, usize, Blocked, 9>::try_bounded(map::Plan::fixed::<1>(), Count::new(1))
        .expect("one resident row");
    let key = Handle::key(0);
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
    assert_eq!(run.remove(key), Some(7));
}
