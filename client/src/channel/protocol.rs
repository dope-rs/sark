use std::convert::Infallible;

use crate::protocol::codec::Codec;
use crate::reply;
use dope::{
    core::driver::{route::Identity, schedule::clock::timer},
    manifold::client::{port, session},
};
use o3::{
    buffer::{pool, resident, segments, storage},
    mem,
};
use reply::decode::Decoder;
use session::ingress;

use crate::{
    config::report,
    exchange::{net, request},
};

pub(crate) struct Protocol<'d, ID: Identity, Tag = (), E = Infallible, F = report::Never>
where
    Tag: net::PoolTag<'d, ID>,
    F: report::raw::Policy<E>,
{
    pub(crate) io: port::Port<'d, pool::Cursor, ID>,
    pub(crate) codec: Codec,
    pub(crate) ingress: ingress::Plan<ingress::Local>,
    pub(crate) transport: net::Transport<'d, ID, Tag, E, F>,
    pub(crate) exchange: Exchange<'d>,
}

pub(crate) struct Exchange<'d> {
    pub(crate) decode: Decoder<'d>,
    pub(crate) requests: request::Request,
    pub(crate) segments: mem::raw::Owner<
        segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    >,
    pub(crate) timer: timer::Timer<'d>,
}
