use dope_core::driver::{schedule, settings};
use dope_test::harness::Executor;
use dope_test::reclaim::Events;
use sark_core::manifold::server::drain;

#[test]
fn event_budget_progress() {
    let mut events = Events::default();
    Executor((), settings::Config::default())
        .try_run(&mut events, |core, _: &mut (), _| {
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
        })
        .expect("native lifecycle");
    events.assert_empty();
}
