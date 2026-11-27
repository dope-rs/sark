use dope::core::driver::{life, settings};
use dope_test::{reclaim::Events, scope::{Driver, Error}};

pub mod body;
pub mod chunked;
pub mod glue;
pub mod keep;
pub mod metadata;
pub mod select;
pub mod skip;

pub fn with_scope(
    config: settings::Config,
    run: impl for<'a, 'd> FnOnce(&mut life::Scope<'a, 'd, Events>),
) {
    let mut reports = Events(Vec::new());
    Driver::new(config).with_scope(
        run,
        &mut reports,
        |result| {
            result.as_ref().map_err(Error::cause).expect("route driver");
        },
    );
    assert!(reports.0.is_empty(), "driver retirement: {:?}", reports.0);
}
