use std::{alloc, time::Duration};

use dope::{
    core::driver::{
        route::{KeyTag, table::conn},
        settings::{self, claim::Needs},
    },
    manifold::timing::{Throughput, interval},
};
use sark_h1::server::{date, listener, run};

#[test]
fn date_keeps_two_owners() {
    assert_eq!(
        alloc::Layout::new::<date::Root<'static, 'static, KeyTag<0>>>(),
        alloc::Layout::new::<(
            interval::Interval<'static, KeyTag<0>>,
            &'static sark_http::field::date::Clock
        )>(),
    );
}

#[test]
fn plan_resolves_domain() {
    let bind = "127.0.0.1:0".parse().expect("loopback bind address");
    let server = listener::Config::<KeyTag<0>, Throughput>::tcp(
        bind,
        conn::Capacity::fixed::<1024>(),
        Duration::from_secs(10),
    )
    .plan::<KeyTag<1>>();
    let baseline = settings::Config::for_profile::<Throughput>();
    let needs = Needs::from_tree(&server).expect("listener claims");
    let (_, _, layout) = server.prepare().expect("H1 receive plan");

    assert!(layout.receive() == baseline.receive());
    type Plan = run::Plan<KeyTag<0>, KeyTag<1>, Throughput>;
    assert_eq!(size_of::<<Plan as settings::Resource>::Domains>(), 0);
    assert_eq!(layout.file_slots().accept().count().raw(), 1024);
    assert!(layout.file_slots().outbound() == baseline.file_slots().outbound());
    assert_eq!(layout.schedule().ready().count().raw(), 1025);
    assert_eq!(layout.schedule().timers().count().raw(), 1025);

    let receive = settings::Receive::fixed::<2, 1>();
    let layout = needs
        .apply_to(baseline.with_receive(receive))
        .expect("caller receive pool");
    assert!(layout.receive() == receive);
}
