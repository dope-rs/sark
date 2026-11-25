use sark_core::{decode, manifold::schedule};
use sark_http::payload::response::status::Code;

use crate::{server::{response, sync::book::{Delayed, Receiving}}, stream};

pub(super) const BODY: u8 = 4;

#[repr(u8)]
pub(in crate::server::sync) enum Phase<'d, R: decode::Decode<'d>> {
    Routed(Delayed<'d, R>),
    Request(sark_core::decode::state::Ready<'d, R::Prepared>),
    Status(Code),
    Head(response::Head<'d>),
    Body(response::Pending<'d>) = BODY,
    Receiving(Receiving<'d, R>),
}

pub(super) type Entry<'a, 'd, R> = schedule::Entry<'a, stream::Key, Phase<'d, R>>;
pub(super) type Vacancy<'a, 'd, R> = schedule::Vacancy<'a, stream::Key, Phase<'d, R>>;
