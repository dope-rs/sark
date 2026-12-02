use sark_http::field::literal;
use sark_http::field::metadata::block;
pub mod bridge;
pub mod build;
pub mod native;
pub mod payload;

use dope_quic::wire::stream::Id;
use sark_core::manifold::stream::Boundary;
use sark_h3::conn::{
    self,
    event::{Event, Token},
    io::{Receive, Send, Step},
    options::{self, Config, Protocol},
};
use sark_http::field::metadata::{
    block::Connect,
    section::{rules, state::Selected},
};

use crate::common::{conn::payload::Write as _, field::entry, message::capacity::Capacity as _};

/// Exhaustive event adapter for deterministic tests.
pub fn next_event<'d, P: rules::Policy, A: rules::Push, H: block::Initial>(
    conn: &mut conn::Connection<'d, P, A, H>,
) -> Result<Option<Event<'d, Selected<P>, P::Block, Token, Id, H>>, conn::Error> {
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

pub fn request(
    sender: &mut conn::Connection<'_, rules::RetainRaw, rules::RejectPush, block::Response>,
    receiver: &mut conn::Connection<'_, rules::RetainRaw, rules::RejectPush, block::Plan>,
) {
    let stream = Id::ZERO;
    let charge = Send::new(sender)
        .headers(
            stream,
            [
                literal!(entry(b":method", b"POST")),
                literal!(entry(b":scheme", b"https")),
                literal!(entry(b":authority", b"example.test")),
                literal!(entry(b":path", b"/upload")),
            ],
            Boundary::More,
        )
        .expect("send request headers");
    let write = sender
        .events()
        .poll_write()
        .expect("poll request write")
        .expect("request write");
    let actual = write.charge();
    Receive::new(receiver)
        .owned(stream, write.into_bytes(), Boundary::More)
        .expect("receive request headers");
    let request_headers = matches!(
        next_event(receiver).expect("poll request event"),
        Some(Event::Headers { message, .. }) if message.stream_id() == stream.into()
    );
    assert_eq!(actual, Some(charge));
    assert!(request_headers);
}
