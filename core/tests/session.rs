use std::time::Duration;

use o3::base::{Zero, time::Positive};
use sark_core::life::session::{Config, ConfigError};

#[test]
fn rejects_zero_windows() {
    let one = Duration::from_secs(1);
    for (age, drain, error) in [
        (Duration::ZERO, one, ConfigError::MaxAge { source: Zero }),
        (
            one,
            Duration::ZERO,
            ConfigError::DrainTimeout { source: Zero },
        ),
    ] {
        assert!(Config::try_new(age, drain) == Err(error));
    }
}

#[test]
fn config_preserves_windows() {
    let [max_age, drain] = [300, 10]
        .map(|secs| Positive::try_new(Duration::from_secs(secs)).expect("positive window"));
    let config = Config::new(max_age, drain);

    assert!((config.age(), config.drain()) == (max_age, drain));
}
