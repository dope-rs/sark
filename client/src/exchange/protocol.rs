use std::convert::Infallible;

use dope::{
    core::driver::{route::Identity, schedule::clock::timer},
    manifold::client::{port, session},
};
use o3::buffer::{pool, resident, segments};
use reply::decode::Decoder;
use crate::reply;
use crate::protocol::codec::Codec;
use session::ingress;

use crate::{
    config::report,
    exchange::{net, request},
};

pub(crate) struct Protocol<
    'd,
    ID: Identity,
    Tag = (),
    E = Infallible,
    F = report::Never,
> where
    Tag: net::PoolTag<'d, ID>,
    F: report::Policy<E>,
{
    pub(crate) io: port::Port<'d, pool::Cursor, ID>,
    pub(crate) codec: Codec,
    pub(crate) decode: Decoder<'d>,
    pub(crate) ingress: ingress::Plan<ingress::Local>,
    pub(crate) transport: net::Transport<'d, ID, Tag, E, F>,
    pub(crate) requests: request::Request,
    pub(crate) response_segments: segments::Pool<resident::Shared<'d>>,
    pub(crate) timer: timer::Timer<'d>,
}
