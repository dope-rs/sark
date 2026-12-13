use dope::core::driver::route::KeyTag;
use dope_test::alloc::Tracker;
use o3::{alloc, depot::capacity::Count};
use sark_client::{
    OriginError,
    channel::{Plan, Topology, dynamic::origin::Lookup},
    config::{
        Config,
        report::{self, Class, Never},
    },
};
use sark_http::uri::{self, target::Target};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn host_allocation_fails() {
    let host = || Config::try_new("127.0.0.1");
    assert!(matches!(
        Tracker::fail_after(0, host),
        Err(alloc::Exhausted)
    ));
    let (config, count) = Tracker::count(host);
    config.expect("owned host");
    assert_eq!(count, 1);
}

#[test]
fn authority_moves_free() {
    let host = String::from("127.0.0.1:8080");
    let peer = String::from("[2001:db8::1]:8080");

    let fixed = Tracker::no_alloc(|| {
        Plan::<KeyTag<0>>::new(Config::new(host).failures(usize::MAX), Topology::new(1, 1))
    });
    let dynamic = Tracker::no_alloc(|| {
        use sark_client::channel::dynamic::Plan;
        Plan::<KeyTag<0>>::new(Config::new(peer).failures(usize::MAX), 1, 1, 1)
    });
    fixed.expect("fixed authority");
    dynamic.expect("dynamic authority");
}

#[test]
fn never_allocates_reports() {
    use std::convert::Infallible;
    let capacity = <Never as Class>::capacity(usize::MAX, usize::MAX)
        .expect("disabled reporting requires no capacity");
    assert_eq!(capacity, Count::EMPTY);
    Tracker::no_alloc(|| <Never as report::Policy<Infallible>>::try_pool(capacity, ()))
        .expect("disabled report pool");
}

#[test]
fn accepts_https_origin() {
    for origin in [
        "https://stgapi.betradar.com",
        "HtTpS://stgapi.betradar.com",
        "HTTP://stgapi.betradar.com",
    ] {
        Plan::<KeyTag<0>>::new(
            Config::try_new(origin).expect("HTTP host allocation"),
            Topology::new(1, 1),
        )
        .expect("HTTP scheme is case-insensitive");
    }
}

#[test]
fn origin_allocation_fails() {
    let target = Target::parse("http://EXAMPLE.test:8080/").expect("origin fixture");
    let copy = || Lookup::try_new(&target)?.try_copy();
    let rejected = Tracker::fail_after(0, copy);
    assert!(matches!(
        rejected,
        Err(OriginError::Allocation(alloc::Exhausted))
    ));
    let (origin, count) = Tracker::count(copy);
    let origin = origin.expect("origin allocation");
    assert_eq!(origin.authority(), "example.test:8080");
    assert_eq!(origin.host(), "example.test");
    assert_eq!(count, 1);
}

#[test]
fn origin_port_overflow() {
    let target = Target::parse("http://127.0.0.1:99999/").expect("decimal URI port");
    assert!(matches!(
        Lookup::try_new(&target),
        Err(OriginError::Port(uri::PortError))
    ));
}
