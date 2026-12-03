use dope_test::reclaim;
use dope::net::link::egress;
use dope::core::executor::Build as _;
use std::{mem, time};

use dope::core::driver::settings;
use dope::core::driver::{life::creation, route::KeyTag};
use dope::core::io::Reclaimed;
use dope::manifold::service::health;
use dope::manifold::timing::Balanced;
use sark_ws::client::{
    self, Config, Error, Layout,
    channel::{PlanError, Port},
};

#[test]
fn handles_are_one_pointer() {
    assert_eq!(
        mem::size_of::<client::Handle<'static, 'static, 'static, ()>>(),
        mem::size_of::<&'static ()>()
    );
    assert_eq!(
        mem::size_of::<client::Logic<'static, 'static, ()>>(),
        mem::size_of::<&()>()
    );
}

#[test]
fn ws_storage_layout() {
    use dope::manifold::network::client::topology::plan;
    let mut retired = reclaim::Events(Vec::new());
    {
        let config = Config::new("127.0.0.1", "/");
        let config = config.expect("WebSocket configuration");
        let plan = Port::factory(config.message(1).outbound(1), 1, 1);
        let plan = plan.expect("WebSocket factory");
        ().run(
            settings::Config::for_profile::<Balanced>(),
            plan,
            (),
            &mut retired,
            |(), storage, _| {
                assert!(matches!(
                    storage
                        .pinned()
                        .get_ref()
                        .plan(time::Duration::ZERO, time::Duration::ZERO),
                    Err(PlanError::Backoff(health::Error::Base))
                ));
                let base = time::Duration::from_millis(1);
                let max = time::Duration::from_millis(2);
                let actual = storage.pinned().get_ref().plan(base, max);
                let expected = plan::Plan::<KeyTag<0>, { u32::MAX as usize }>::new(
                    1,
                    plan::Spec::new(base, max)
                        .expect("valid backoff")
                        .with_egress(egress::Config::shared(
                            egress::Credit::new(
                                egress::Entries::new(2),
                                egress::Resident::new(16_523),
                            ),
                        )),
                );
                let actual = actual.expect("installed WebSocket plan");
                let expected = expected.expect("expected WebSocket plan");
                assert!(
                    actual == expected,
                    "the installed WebSocket port retains its exact egress plan"
                );
            },
            |native| native.expect("WebSocket storage lifecycle"),
        );
    };
    let retired = retired.0;
    assert!(
        retired
            .iter()
            .all(|event| matches!(event, Reclaimed::Shutdown)),
        "unexpected reports client completion: {retired:?}"
    );
}

#[test]
fn ws_storage_bounds() {
    let config = Config::new("127.0.0.1", "/");
    let config = config.expect("WebSocket configuration");
    assert!(matches!(
        Port::factory(config, 0, 1),
        Err(Error::Layout(Layout::EntryZero { lanes: 0, each: 1 }))
    ));
    let config = Config::new("127.0.0.1", "/");
    let config = config.expect("WebSocket configuration");
    assert!(Port::factory(config.outbound(usize::MAX), 1, 1).is_ok());
    let config = Config::new("127.0.0.1", "/");
    let config = config.expect("WebSocket configuration");
    assert!(matches!(
        Port::factory(config.message(usize::MAX).outbound(usize::MAX), 1, 1),
        Err(Error::Layout(Layout::Resident {
            base: usize::MAX,
            added: 14,
        }))
    ));
}
