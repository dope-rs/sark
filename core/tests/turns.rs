pub mod common;
use std::mem;

use dope_test::alloc::Tracker;
use sark_core::manifold::schedule::{self, Activation, Report, Wake};

use common::schedule::{Drive as _, Rows, TURN, turns::*};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn preserves_continuations() {
    let mut run = Rows::try_runtime::<_, 1>().expect("one row");
    let key = Rows::key(0);
    Rows::try_insert(&mut run, key, Stage::Head, Activation::control(None)).expect("head");
    let mut writer = Writer {
        remaining: 5,
        ..Writer::default()
    };
    let measure = Tracker::begin();
    for stage in [Stage::Body, Stage::Trailer] {
        assert!(writer.drive(&mut run) == TURN);
        assert!(!run.has_runnable());
        if matches!(stage, Stage::Body) {
            run.wake_egress();
        } else {
            assert_eq!(run.wake(Wake::Stream(key)), 1);
        }
        assert!(writer.drive(&mut run) == TURN);
        assert_eq!(run.get(key), Some(&stage));
    }
    let report = writer.drive(&mut run);
    assert_eq!((report.turns, report.completed), (1, 1));
    assert_eq!(measure.finish().allocations, 0);
    assert!(run.is_empty());
    assert_eq!(
        (writer.control, writer.data, writer.closed, writer.idle),
        (3, 2, 1, 0)
    );
    assert_eq!(mem::size_of::<schedule::ControlTurn<Blocked>>(), 3);
    assert_eq!(mem::size_of::<schedule::DataTurn<Blocked>>(), 2);
}

#[test]
fn preserves_idle_owner() {
    for (start, control, data) in [
        (None, 0, 0),
        (Some(Activation::control(None)), 1, 0),
        (Some(Activation::data(None)), 0, 1),
    ] {
        let mut run = Rows::try_runtime::<_, 1>().expect("one row");
        let key = Rows::key(0);
        let mut writer = Writer::default();
        let measure = Tracker::begin();
        if let Some(next) = start {
            Rows::try_insert(&mut run, key, Stage::Body, next).expect("vacant owner");
        } else {
            run.try_vacant(key)
                .expect("vacant owner")
                .insert(Stage::Body);
        }
        assert!(writer.drive(&mut run) == Report::default());
        assert_eq!(run.has_runnable(), start.is_some());
        writer.remaining = 1;
        assert_eq!(writer.drive(&mut run).turns, control + data);
        assert_eq!(measure.finish().allocations, 0);
        assert!(!run.has_runnable());
        assert!(matches!(run.get(key), Some(Stage::Body)));
        assert_eq!(
            (writer.control, writer.data, writer.idle),
            (control, data, control)
        );
        assert_eq!(writer.closed, 0);
    }
}
