use dope_core::driver::{schedule, settings};
use dope_core::executor::Build as _;
use dope_test::reclaim::Events;
use sark_core::manifold::server::drain;

#[test]
fn event_budget_progress() {
    let mut events = Events::default();
    ().run(
        settings::Config::default(),
        (),
        (),
        &mut events,
        |(), _, core| {
            let (_, _, sched) = core.split();
            let active = sched.begin();
            let work = active.turn().app();
            {
                let _share = work.share::<2>();
                let mut drain = drain::Events::new(work);
                for _ in 0..schedule::LIMIT / 2 {
                    let _permit = drain.permit().expect("an event turn remains available");
                }
                assert!(drain.permit().is_none());
                assert_eq!(work.remaining(), 0);

                let report = drain.finish();
                assert!(report.has_drained());
                assert!(report.is_exhausted());
            }
            assert_eq!(work.remaining(), schedule::LIMIT / 2);
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        events.0.is_empty(),
        "unexpected reclaimed operations: {:?}",
        events.0
    );
}
