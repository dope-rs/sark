pub mod common;

use common::headers;
use o3::depot::map;
use sark_core::manifold::{
    schedule::{Activation, Egress, Quiescence, Runtime},
    stream::Boundary,
};
use sark_h2::conn::{DataBlock, config::Config, machine::Connection};
use sark_http::field::metadata::block::Response;

#[test]
fn last_data_release() {
    let mut client = Connection::<Response>::with_config(Config {
        stream_capacity: 1,
        ..Config::default()
    })
    .expect("client");
    let key = client
        .egress()
        .request_key(headers::GET, Boundary::End)
        .expect("stream");
    let mut run =
        Runtime::<_, (), DataBlock>::try_bounded(map::Plan::fixed::<1>(), ()).expect("one stream");
    run.try_vacant(key).expect("vacant").insert(());
    let mut row = run.entry(key).expect("stream");
    row.activate(Activation::data(Some(DataBlock::Egress)));
    row.discard();

    assert!(run.progress(Egress::Unchanged) == Quiescence::Quiet);
    assert!(run.progress(Egress::Released) == Quiescence::Busy);
    run.wake_egress();
    assert!(run.progress(Egress::Released) == Quiescence::Quiet);

    run.try_vacant(key).expect("retired").insert(());
    run.entry(key)
        .expect("stream")
        .activate(Activation::control(Some(DataBlock::Egress)));
    assert!(run.progress(Egress::Released) == Quiescence::Busy);
    assert!(!run.has_runnable());
    run.wake_egress();
    assert!(run.has_runnable());
}
