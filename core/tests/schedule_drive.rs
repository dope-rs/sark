pub mod common;

use dope_test::alloc::Tracker;
use sark_core::manifold::schedule::Activation;

use common::schedule::{Drive as _, Rows, drive::Driver};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn retains_blocked_work() {
    let mut run = Rows::try_runtime::<_, 2>().expect("two rows");
    let mut driver = Driver {
        remaining: 1,
        probes: 0,
    };
    assert_eq!(driver.drive(&mut run).turns, 0);
    assert_eq!(driver.probes, 0);
    let keys = [0, 1].map(Rows::key);
    for start in [Activation::control(None), Activation::data(None)] {
        for key in keys {
            Rows::try_insert(&mut run, key, 0, start).expect("scheduled owner");
        }
        let mut round = run.round::<false>();
        drop(round.next_entry().expect("first selection"));
        drop(round.next_entry().expect("second bounded selection"));
        assert!(round.next_entry().is_none());
        assert_eq!(round.finish().1.turns, 0);
        *run.entry(keys[0]).expect("first scheduled owner").get_mut() += 4;
        for (budget, first, second) in [(1, 5, 0), (2, 6, 1)] {
            let mut driver = Driver {
                remaining: budget,
                probes: 0,
            };
            let measure = Tracker::begin();
            let report = driver.drive(&mut run);
            assert_eq!(measure.finish().allocations, 0);
            assert_eq!(report.turns, budget);
            assert_eq!(driver.probes, 2);
            assert_eq!(run.get(keys[0]), Some(&first));
            assert_eq!(run.get(keys[1]), Some(&second));
        }
        run.clear();
    }
}

#[test]
fn alternates_one_permit() {
    let mut run = Rows::try_runtime::<_, 2>().expect("two rows");
    let [control, data] = [0, 1].map(Rows::key);
    Rows::try_insert(&mut run, control, 0, Activation::control(None)).expect("control");
    Rows::try_insert(&mut run, data, 0, Activation::data(None)).expect("data");
    for [first, second] in [[1, 0], [1, 1], [2, 1], [2, 2]] {
        let mut driver = Driver {
            remaining: 1,
            probes: 0,
        };
        assert_eq!(driver.drive(&mut run).turns, 1);
        assert_eq!(driver.probes, 2);
        assert_eq!(run.get(control), Some(&first));
        assert_eq!(run.get(data), Some(&second));
    }
}
