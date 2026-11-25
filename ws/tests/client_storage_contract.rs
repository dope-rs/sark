use std::{mem, time};

use dope::core::driver::route::KeyTag;
use dope::core::driver::settings;
use dope::core::io::Reclaimed;
use dope::manifold::service::health;
use dope::manifold::timing::Balanced;
use dope::manifold::network::connection::egress;
use dope::runtime::executor::session;
use dope_test::scope::{Driver, Run};
use sark_ws::client::{
    self, Config, Error, Layout,
    channel::{Factory, PlanError, Port},
};

#[test]
fn handles_are_one_pointer() {
    assert_eq!(
        mem::size_of::<client::Handle<'static, 'static, 'static, ()>>(),
        mem::size_of::<&'static ()>()
    );
    assert_eq!(
        mem::size_of::<(client::Logic<()>, &())>(),
        mem::size_of::<&()>()
    );
}

#[test]
fn ws_storage_layout() {
    use dope::manifold::network::client::topology::plan;
    let mut retired = Vec::new();
    {
        let config = Config::new("127.0.0.1", "/");
        let config = config.expect("WebSocket configuration");
        let plan = Port::factory(config.message(1).outbound(1), 1, 1);
        let plan = plan.expect("WebSocket factory");
        Driver::new(settings::Config::for_profile::<Balanced>()).try_run(
            plan,
            Run::new(|storage: dope::core::driver::storage::Loan<'_, '_, '_, Factory>, _: session::Session<'_, '_, '_, ()>| {
                    assert!(matches!(
                        storage.pinned().get_ref()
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
                            .with_egress(dope::net::link::egress::Config::shared(dope::net::link::egress::Credit::new(
                                dope::net::link::egress::Entries::new(2),
                                dope::net::link::egress::Resident::new(16_523),
                            ))),
                    );
                    let actual = actual.expect("installed WebSocket plan");
                    let expected = expected.expect("expected WebSocket plan");
                    assert!(
                        actual == expected,
                        "the installed WebSocket port retains its exact egress plan"
                    );
            }),
            |event| retired.push(event),
            |result| {
                match &result {
                    Ok(()) => {}
                    Err(dope_test::scope::Error::Create(cause)) => {
                        Err::<(), _>(cause.kind()).expect("WebSocket driver");
                    }
                    Err(dope_test::scope::Error::Close(cause)) => {
                        Err::<(), _>(cause.cause().map_storage(|rejected| &rejected.cause))
                            .expect("WebSocket storage");
                    }
                }
            },
        );
    };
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
