use std::{convert::Infallible, num::NonZero};

use dope::core::driver::settings;
use dope::manifold::app::receive::limits::Budget;
use o3::{
    buffer::{resident, storage::Shared},
    depot::{map::keyed::exact::phase, queue::indexed::lanes::entry},
    mem::slot,
};
use sark_core::{
    body::{self, admit, credit::Limits, flow},
    request::{self, binding},
    route,
};
use sark_http::field::metadata::section::rules::RejectPush;
use sark_http::field::metadata::{block, section::storage};
#[doc(hidden)]
pub use target::Target;

use crate::{
    conn::{
        config, event,
        machine::{self, ready},
    },
    frame,
};

pub mod app;
pub mod lane;
pub mod payload;
#[doc(hidden)]
pub mod response;
#[doc(hidden)]
pub mod runtime;
pub mod service;
mod target;
pub mod task;
use task::run;

type Connection<'d, F, E = event::Retirement> =
    machine::Connection<'d, block::Plan, F, Shared<resident::State<'d>>, RejectPush, E>;
type Incoming<'a, 'd, F, E> =
    ready::Incoming<'a, 'd, block::Plan, F, Shared<resident::State<'d>>, RejectPush, E>;
type Selected<'row, I, const N: usize = { task::WORK_LANES }> =
    entry::raw::Slot<'row, crate::Key, I, N, phase::Occupied>;
type Vacant<'row, I, const N: usize = { task::WORK_LANES }> =
    entry::raw::Slot<'row, crate::Key, I, N, phase::Vacant>;
type Buffered<'d, H, C, Phase = admit::Open> =
    slot::Product<(), (), H, flow::Receiver<'d, C, Infallible, Infallible, Phase>>;

type RoutedInput<'a, 'account, 'row, 'meta, 'work, 'd, I, O, X, const N: usize> =
    run::Input<'a, 'account, 'meta, 'work, 'd, Selected<'row, I, N>, O, X>;

type RequestHead<Q> = <<Q as route::Schema>::Head as request::Projection<Q>>::Data<storage::Bytes>;
type ParsedHead<Q> = binding::Parsed<binding::Head<storage::Bytes, <Q as route::Schema>::Frame>, Q>;

/// HTTP/2 request, connection, and outbound bounds.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Config {
    pub max_request_body_bytes: usize,
    /// Maximum retained transport owners in one buffered request body.
    pub max_request_body_chunks: usize,
    pub max_connection_body_bytes: usize,
    /// Maximum retained transport owners across all request bodies.
    pub max_connection_body_chunks: usize,
    pub max_outbound_bytes: usize,
}

pub const DEFAULT_MAX_REQUEST_BODY_CHUNKS: usize = body::DEFAULT_MAX_REQUEST_CHUNKS;
pub const DEFAULT_MAX_CONNECTION_BODY_CHUNKS: usize = body::DEFAULT_MAX_CONNECTION_CHUNKS;

impl Config {
    pub fn validate(self) -> Result<Self, ConfigError> {
        if self.max_outbound_bytes == 0 {
            return Err(ConfigError::ZeroOutbound);
        }
        Ok(self)
    }

    #[doc(hidden)]
    pub const fn request(self, bytes: usize) -> Limits {
        Limits::new(bytes, self.max_request_body_chunks)
    }

    #[doc(hidden)]
    pub const fn connection(self) -> Limits {
        Limits::new(
            self.max_connection_body_bytes,
            self.max_connection_body_chunks,
        )
    }
}

/// Server limits and protocol settings awaiting joint connection admission.
pub struct Plan<I = settings::Receive, L = Config, P = config::Config> {
    config: L,
    receive: I,
    protocol: P,
}

impl Plan {
    pub fn new(config: Config, receive: settings::Receive) -> Result<Self, ConfigError> {
        Ok(Self {
            config: config.validate()?,
            receive,
            protocol: config::Config::default(),
        })
    }

    /// Selects protocol storage and settings before their single admission.
    /// Receive geometry and outbound headroom remain derived from server limits.
    pub fn with_config(mut self, protocol: config::Config) -> Self {
        self.protocol = protocol;
        self
    }

    /// Selects per-connection stream storage before protocol admission.
    pub fn with_streams(mut self, streams: NonZero<usize>) -> Self {
        self.protocol.stream_capacity = streams.get();
        self
    }

    pub const fn config(&self) -> Config {
        self.config
    }

    pub const fn receive(&self) -> settings::Receive {
        self.receive
    }

    #[doc(hidden)]
    pub const fn resident_len(&self) -> usize {
        self.receive.buffers().into_nonzero().get() as usize
            * self.receive.buffer_len().into_nonzero().get() as usize
    }

    pub fn build(&self) -> Result<config::Config<config::Header>, config::Error> {
        self.build_for(self.protocol.stream_capacity)
    }

    pub fn build_for(
        &self,
        streams: usize,
    ) -> Result<config::Config<config::Header>, config::Error> {
        let payload = self
            .protocol
            .payload_capacity
            .extend(self.config.max_connection_body_chunks)
            .map_err(config::Error::PayloadCapacity)?;
        let buffer = self.receive.buffer_len().into_nonzero();
        let local = self.protocol.local_settings;
        let data_gap = frame::HEADER_LEN + local.max_frame_size.into_usize();
        let header = config::Header::new(self.protocol.hpack_encoder)?;
        Ok(config::Config {
            local_settings: local,
            recv_window_target: self.protocol.recv_window_target,
            stream_capacity: streams,
            payload_capacity: payload,
            inbound_capacity: buffer.get() as usize + data_gap - 1,
            outbound_capacity: header.outbound(self.config.max_outbound_bytes, data_gap)?,
            hpack_encoder: header,
        })
    }

    pub fn admit(
        self,
        bytes: usize,
    ) -> Result<Plan<Budget, Config, config::Config<config::Header>>, config::Error> {
        let protocol = self.build()?;
        let per = crate::INGRESS_RETENTION
            .try_limit(bytes)
            .map_err(config::Error::IngressBudgetOverflow)?;
        Ok(Plan {
            config: self.config,
            receive: Budget::new(per, self.resident_len()),
            protocol,
        })
    }
}

impl Plan<Budget, Config, config::Config<config::Header>> {
    pub fn try_connect<const CONNECT: bool>(
        mut self,
    ) -> Result<Plan<Budget, Config, config::Validated<block::Plan>>, config::Error> {
        self.protocol.local_settings.enable_connect_protocol = if CONNECT {
            block::Connect::Enabled
        } else {
            block::Connect::Disabled
        };
        Ok(Plan {
            config: self.config,
            receive: self.receive,
            protocol: self.protocol.validate()?,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConfigError {
    ZeroOutbound,
}
