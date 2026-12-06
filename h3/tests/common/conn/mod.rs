use sark_http::field::metadata::block;
pub mod bridge;
pub mod build;
pub mod native;
pub mod payload;

use dope_quic::wire::stream::Id;
use sark_h3::conn::{
    self,
    event::{Event, Token},
    io::Step,
    options::{self, Config, Protocol},
};
use sark_http::field::metadata::{
    block::Connect,
    section::{self, rules, state::Selected},
};

use crate::common::message::capacity::Capacity as _;

type Queued<'d, P, H> = Event<'d, Selected<P>, <P as section::Policy>::Block, Token, Id, H>;

/// Exhaustive event adapter for deterministic tests.
pub(crate) fn next_event<'d, P: rules::Policy, A: rules::Push, H: block::Initial>(
    conn: &mut conn::Connection<'d, P, A, H>,
) -> Result<Option<Queued<'d, P, H>>, conn::Error> {
    loop {
        match conn.events().poll_token()? {
            Step::Item(event) => return Ok(Some(event)),
            Step::More => {}
            Step::Idle => return Ok(None),
        }
    }
}

pub trait Connection: Sized {
    fn try_limited() -> Result<Self, options::Error>;
    fn try_qpack() -> Result<Self, options::Error>;
    fn try_validate(connect: Connect) -> Result<Self, options::Error>;
    fn try_bounded() -> Result<Self, options::Error>;
}

impl<'d, H: block::Initial> Connection
    for conn::Connection<'d, rules::RetainRaw, rules::RejectPush, H>
{
    fn try_limited() -> Result<Self, options::Error> {
        let mut config = Config::qpack();
        config.egress.wire_bytes = 2;
        Self::with_config(config)
    }
    fn try_qpack() -> Result<Self, options::Error> {
        Self::with_config(Config::qpack())
    }
    fn try_validate(connect: Connect) -> Result<Self, options::Error> {
        Self::with_config(Config {
            protocol: Protocol {
                extended_connect: connect,
                ..Protocol::default()
            },
            ..Config::default()
        })
    }
    fn try_bounded() -> Result<Self, options::Error> {
        Self::with_config(Config::single())
    }
}
