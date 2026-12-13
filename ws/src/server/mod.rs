use o3::buffer::bytes::window::Snapshot;
use sark_core::manifold::duplex;

use crate::inbound;

pub mod app;
mod budget;
pub(crate) use budget::Budget;
mod error;
mod output;
mod response;
mod session;
mod single;
mod sources;

pub use error::Error;
pub use response::Response;
pub use session::Session;
pub use single::Single;

pub trait Upgrade<'state, State>:
    duplex::Route<'state, State, Session = Session<Self::Handler>>
{
    type Handler: app::Sink + 'state;
}

impl<'state, State, R, H: app::Sink + 'state> Upgrade<'state, State> for R
where
    R: duplex::Route<'state, State, Session = Session<H>>,
{
    type Handler = H;
}

const WS_MAX_FRAME: usize = 16 * 1024 * 1024;
const WS_MAX_ACC: usize = WS_MAX_FRAME + 64 * 1024;
type Acc = Snapshot<WS_MAX_ACC>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Active,
    MessageTooBig,
    /// The fault was reported; its close frame still needs output capacity.
    Rejected(inbound::Code),
    Closed,
}

struct ConnState {
    phase: Phase,
    eof: bool,
    acc: Acc,
    inbound: inbound::Inbound<inbound::ClientPeer>,
}

impl ConnState {
    fn new(message: usize) -> Self {
        Self {
            phase: Phase::Active,
            eof: false,
            acc: Acc::new(),
            inbound: inbound::Inbound::new(message),
        }
    }
}

#[derive(Clone, Copy)]
pub enum Message<'a> {
    Text(&'a str),
    Binary(&'a [u8]),
}

/// Validated opening request, borrowed until its response is committed.
/// Authorize its origin and credentials through [`app::Sink::opening`].
#[derive(Clone, Copy, Debug)]
pub struct Opening<'a> {
    pub authority: &'a str,
    pub target: &'a str,
    pub origin: Option<&'a [u8]>,
    pub cookie: Option<&'a [u8]>,
}
