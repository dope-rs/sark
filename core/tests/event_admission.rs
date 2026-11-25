use dope_core::driver::{ schedule, settings};
use dope_test::scope::{self, Driver};
use sark_core::manifold::server::drain;

#[test]
fn event_budget_records_progress() {
    let mut reports1 = Vec::new();
    Driver::new(settings::Config::default()).with_scope(
        |scope| {
            let (_, _, mut sched) = scope.split();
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
        |event| reports1.push(event),
        |result| {
            result
                .as_ref()
                .map_err(scope::Error::cause)
                .expect("driver lifetime");
        },
    );
    assert!(
        reports1.is_empty(),
        "identity-only scope returned I/O: {reports1:?}"
    );
}
