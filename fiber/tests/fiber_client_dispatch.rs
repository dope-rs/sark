pub mod common;

use std::time::Duration;

use common::client::{
    config::FLAVORS,
    retry::AGGRESSIVE,
    runtime::{cases::request::Request, peer},
};
use dope::core::executor::task::time::budget;
use dope_test::harness::peer::TcpAcceptor;
use sark_client::config::{Config, Stage};
use sark_client::{Error, Safety, timeout};

#[test]
fn dispatch_before_submit() {
    let mut acceptor = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("dispatch listener");
    let addr = acceptor.local_addr().expect("listener address");
    for flavor in FLAVORS {
        let config = Config::new(addr.to_string())
            .retry(AGGRESSIVE)
            .timeout(Duration::from_secs(3))
            .limit(Stage::Dispatch, Duration::ZERO);
        Request::get(flavor, addr, config, "/")
            .try_run(|outcome| {
                let failure = outcome.err().expect("dispatch limit");
                assert!(matches!(failure.cause(), Error::Timeout(error)
                    if error.phase() == timeout::Phase::Dispatch
                        && error.elapsed() == budget::Elapsed::Limit));
                assert_eq!(failure.attempt(), 1);
                assert_eq!(failure.safety(), Safety::BeforeSubmit);
            })
            .unwrap_or_else(|cause| {
                panic!("{}: {:?}", "dispatch request execution", cause.cause())
            });
        peer::empty(&mut acceptor).expect("no request bytes published");
    }
}
