pub mod common;
use std::{cell::Cell, ptr};

use common::schedule::{Drive as _, Rows, TURN, remove::Reject};
use dope_test::alloc::Tracker;
use sark_core::manifold::schedule::Activation;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn settle_control_failure() {
    for retain in [false, true] {
        let mut run = Rows::try_runtime::<_, 1>().expect("one row");
        let key = Rows::key(0);
        let value = Box::new(7);
        let address = ptr::from_ref(&*value);
        Rows::try_insert(&mut run, key, value, Activation::control(None)).expect("control owner");
        let dropped = Cell::new(false);
        let mut driver = Reject {
            calls: 0,
            settled: None,
            retain,
            dropped: &dropped,
        };
        let measure = Tracker::begin();
        let report = driver.drive(&mut run);
        assert_eq!(measure.finish().allocations, 0);
        assert_eq!(driver.calls, 1);
        assert!(matches!(driver.settled, Some((7, 1, Err(13), true))));
        assert!(report == TURN);
        assert!(!run.has_runnable());
        assert_eq!(
            run.get(key).map(|value| ptr::from_ref(&**value)),
            retain.then_some(address)
        );
    }
}
