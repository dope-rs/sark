use sark_core::manifold::schedule;
use sark_http::payload::response::status::Code;

use crate::{server::response, stream};

pub(super) const BODY: u8 = 4;
pub const INPUT: u8 = 0;
pub const HEAD: u8 = 2;

#[repr(u8)]
pub enum Phase<'d, R: crate::server::sync::Dispatch<'d>> {
    Input(R::Incoming) = INPUT,
    Status(Code),
    Head(response::Head<'d>) = HEAD,
    Body(response::Pending<'d>) = BODY,
}

pub type Entry<'a, 'd, R> = schedule::Entry<'a, stream::Key, Phase<'d, R>>;
pub(super) type Vacancy<'a, 'd, R> = schedule::Vacancy<'a, stream::Key, Phase<'d, R>>;

pub type InputVacant<'a, 'd, R> = schedule::Vacant<
    'a, stream::Key, Phase<'d, R>, crate::conn::DataBlock,
>;
