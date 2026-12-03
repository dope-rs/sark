use dope::core::driver::route::table::conn;
use dope_test::alloc::Tracker;
use sark_grpc::server::{Bank, config::Limits};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn drops_prefix() {
    use o3::alloc;

    let cap = conn::Capacity::fixed::<4>().count();
    let limits = Limits::default().try_calls(1).expect("one call");
    let (result, cold) = Tracker::measure(|| Bank::<()>::try_new(cap, limits));
    let bank = result.expect("readiness residents");
    assert_eq!(cold[2], 0);
    let ((), freed) = Tracker::measure(|| drop(bank));
    assert_eq!(freed, [0, 0, cold[0], cold[1]]);

    for fail in 0..cold[0] {
        let (result, usage) =
            Tracker::measure(|| Tracker::fail_after(fail, || Bank::<()>::try_new(cap, limits)));
        assert_eq!(
            result.err().expect("readiness allocation failure"),
            alloc::Error::Exhausted
        );
        assert_eq!(usage[0], fail);
        assert_eq!(usage[2], fail);
        assert_eq!(usage[1], usage[3]);
    }
}
