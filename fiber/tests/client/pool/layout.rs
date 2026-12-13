use dope::core::driver::route::KeyTag;
use dope_fiber::reply::layout;
use sark_client::{
    channel::{Plan, Topology},
    config::{Config, Error},
};

#[test]
fn rejects_overflow() {
    let half = usize::MAX / 2 + 1;
    let errors = [(usize::MAX, 2, None), (half, 1, None), (2, 1, Some(half))].map(
        |(lanes, limit, queue)| {
            let mut config = Config::try_new("127.0.0.1")
                .expect("HTTP host allocation")
                .request_pool(1, 1)
                .inflight(limit);
            if let Some(bytes) = queue {
                config = config.queue_bytes(bytes);
            }
            Plan::<KeyTag<0>>::new(config, Topology::new(lanes, 1)).err()
        },
    );
    std::assert_matches!(
        errors,
        [
            Some(Error::ResponseEntries),
            Some(Error::ResponseItems),
            Some(Error::ResponseBytes)
        ]
    );
}

#[test]
fn preserves_exact_cause() {
    let errors = [0, 1].map(|lanes| {
        let config = Config::try_new("127.0.0.1").expect("HTTP host allocation");
        let config = if lanes == 0 {
            config
        } else {
            config.inflight(0)
        };
        Plan::<KeyTag<0>>::new(config, Topology::new(lanes, 1)).err()
    });
    std::assert_matches!(
        errors,
        [
            Some(Error::ResponseLayout(layout::Error::ZeroLanes)),
            Some(Error::ResponseLayout(layout::Error::ZeroEntries))
        ]
    );
}
