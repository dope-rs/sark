use std::net;

use dope::core::io::socket;
use dope::core::io::socket::option;
use dope::manifold;
use dope::manifold::app::env::quota;
use dope::manifold::network::{conn::egress, listener::config};
use dope::net::tcp;
use o3::buffer::{bytes::window::Snapshot, storage};
use sark_core::duplex;

use crate::inbound;

pub mod app;
mod error;
mod output;
mod response;
mod session;
mod sources;

pub use error::Error;
pub use response::Response;
pub use session::Session;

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

const DEFAULT_MAX_MESSAGE: usize = 16 * 1024 * 1024;
const WS_MAX_FRAME: usize = 16 * 1024 * 1024;
const WS_MAX_ACC: usize = WS_MAX_FRAME + 64 * 1024;
type Acc = Snapshot<WS_MAX_ACC>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Handshake,
    /// The complete opening prefix is retained until output can be reserved.
    Opening,
    /// The opening failure was reported; its HTTP rejection still needs output.
    OpeningRejected,
    Active,
    MessageTooBig,
    /// The fault was reported; its close frame still needs output capacity.
    Rejected(inbound::Code),
    Closed,
}

pub struct ConnState<P = Option<(egress::NonEmpty<storage::Shared>, ())>> {
    phase: Phase,
    eof: bool,
    pending: P,
    pub(super) acc: Acc,
    pub(super) inbound: inbound::Inbound<inbound::ClientPeer>,
}

impl Default for ConnState {
    fn default() -> Self {
        Self::new(Phase::Handshake, DEFAULT_MAX_MESSAGE)
    }
}

impl<P: Default> ConnState<P> {
    fn new(phase: Phase, message: usize) -> Self {
        Self {
            phase,
            eof: false,
            pending: P::default(),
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

pub struct Config {
    pub bind: net::SocketAddr,
    pub max_connections: usize,
    pub per_ip: Option<quota::PerIp>,
    pub backlog: socket::Backlog,
    /// Exact opening target; an empty string accepts any target.
    pub path: String,
    /// Maximum payload bytes in one frame, capped at 16 MiB.
    pub max_frame_payload: usize,
    /// Maximum aggregate payload bytes in one data message across its fragments.
    /// Zero accepts only empty data messages; control frames remain independent.
    pub max_message_size: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConfigError {
    Listener(manifold::ConfigError),
}

impl Config {
    pub fn prepare<H: app::Sink>(
        self,
        user: H,
    ) -> Result<(config::Prepared<tcp::Tcp>, app::App<H>), ConfigError> {
        let Config {
            bind,
            max_connections: max,
            per_ip: limit,
            backlog,
            path,
            max_frame_payload: frame,
            max_message_size: message,
        } = self;
        let listener = config::Config::<tcp::Tcp> {
            max_connections: max,
            per_ip: limit,
            direct_flights: max.into(),
            bind,
            backlog,
            stream: tcp::StreamConfig {
                no_delay: Some(option::Switch::On),
                ..Default::default()
            },
            transport: socket::Config::for_tcp(Some(socket::Reuse::Port), None),
            egress: Default::default(),
        }
        .try_prepare()
        .map_err(ConfigError::Listener)?;
        Ok((listener, app::App::new(user, path, frame, message)))
    }
}
