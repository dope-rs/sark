use std::num::NonZero;

use sark_client::{Error, Failure, Safety, protocol::retry::Policy};

pub const STALE: Failure = Failure::new(Error::NotConnected, Safety::BeforeSubmit);

pub const AGGRESSIVE: Policy = Policy {
    idempotent_attempts: NonZero::<u8>::MIN.saturating_add(7),
    non_idempotent_attempts: NonZero::<u8>::MIN.saturating_add(7),
    reconnect_on_stale_non_idempotent: true,
};
