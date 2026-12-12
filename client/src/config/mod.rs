use std::time;

use crate::{
    protocol::{
        codec::{Codec, Limits},
        retry,
    },
    reply,
};
use dope::{
    manifold::client::{port, session::ingress},
    net::link::egress,
};
use o3::{
    alloc::{self, StrExt as _},
    buffer::{pool, segments},
    depot::capacity,
};
use reply::decode::Policy;

use crate::exchange::{net, request};

mod decode;
mod error;
mod guard;
#[doc(hidden)]
pub mod report;

pub(crate) use decode::Decode;
pub use error::Error;
pub(crate) use guard::Guard;

pub const DEFAULT_REQUEST_SLOTS: u32 = 256;
pub const DEFAULT_REQUEST_CAPACITY: u32 = 64 * 1024;

const DEFAULT_REQUEST_TIMEOUT: time::Duration = time::Duration::from_secs(15);
const DEFAULT_HEAD_TIMEOUT: time::Duration = time::Duration::from_secs(5);
const SEGMENTS: u32 = 16 * 1024;

/// Request stages with optional caps inside the total timeout.
#[derive(Clone, Copy, Debug)]
pub enum Stage {
    Dispatch,
    Head,
    Decode,
}

pub struct Config {
    host: String,
    decode: Decode,
    request: request::Policy,
    wire: Limits,
    wire_memory: usize,
    transport: Transport,
    request_slots: u32,
    request_capacity: u32,
}

struct Transport {
    idle_timeout: time::Duration,
    max_inflight: usize,
    queue_capacity: usize,
    retained_failures: usize,
}

pub(super) struct Plan {
    pub(super) codec: Codec,
    pub(super) decode: Decode,
    pub(super) ingress: ingress::Plan<ingress::Local>,
    pub(super) staging: port::Plan<pool::Cursor>,
    pub(super) requests: request::Plan,
    pub(super) transport: net::Plan,
}

impl Config {
    pub fn new(host: String) -> Self {
        Self {
            host,
            decode: Decode::default(),
            request: request::Policy {
                max_redirects: 10,
                retry: retry::Policy::default(),
                timeout: DEFAULT_REQUEST_TIMEOUT,
                dispatch_timeout: time::Duration::MAX,
                head_timeout: DEFAULT_HEAD_TIMEOUT,
                decode_timeout: time::Duration::MAX,
            },
            wire: Limits::DEFAULT,
            wire_memory: Limits::DEFAULT.head_bytes() + Limits::DEFAULT.body_bytes(),
            transport: Transport {
                idle_timeout: time::Duration::from_secs(30),
                max_inflight: 256,
                queue_capacity: 64 * 1024 * 1024,
                retained_failures: 1,
            },
            request_slots: DEFAULT_REQUEST_SLOTS,
            request_capacity: DEFAULT_REQUEST_CAPACITY,
        }
    }

    pub fn try_new(host: &str) -> Result<Self, alloc::Exhausted> {
        Ok(Self::new(host.try_to_owned()?))
    }

    pub fn decode(mut self, policy: Policy) -> Self {
        self.decode.policy = policy;
        self
    }

    pub fn head_limit(mut self, bytes: usize) -> Self {
        self.wire = Limits::new(bytes, self.wire.body_bytes());
        self
    }

    pub fn wire_limit(mut self, bytes: usize) -> Self {
        self.wire = Limits::new(self.wire.head_bytes(), bytes);
        self
    }

    pub fn plain_limit(mut self, bytes: usize) -> Self {
        self.decode.body_limit = bytes;
        self
    }

    pub fn wire_memory(mut self, bytes: usize) -> Self {
        self.wire_memory = bytes;
        self
    }

    pub fn plain_memory(mut self, bytes: usize) -> Self {
        self.decode.resident_capacity = bytes;
        self
    }

    /// Sets the logical response bytes available to each connection lane.
    pub fn queue_bytes(mut self, bytes: usize) -> Self {
        self.transport.queue_capacity = bytes;
        self
    }

    pub fn retry(mut self, retry: retry::Policy) -> Self {
        self.request.retry = retry;
        self
    }

    pub fn idle_timeout(mut self, idle: time::Duration) -> Self {
        self.transport.idle_timeout = idle;
        self
    }

    /// Bounds dispatch, retries/backoff, redirects, response collection and decode
    /// within one absolute deadline. For streams, only dispatch is bounded;
    /// response event deadlines remain the caller's responsibility.
    pub fn timeout(mut self, duration: time::Duration) -> Self {
        self.request.timeout = duration;
        self
    }

    /// Bounds the selected stage within the remaining request timeout.
    /// Dispatch applies per attempt, Head per collected head, and Decode per response.
    /// Head defaults to five seconds; Dispatch and Decode have no narrower limit.
    pub fn limit(mut self, stage: Stage, duration: time::Duration) -> Self {
        match stage {
            Stage::Dispatch => self.request.dispatch_timeout = duration,
            Stage::Head => self.request.head_timeout = duration,
            Stage::Decode => self.request.decode_timeout = duration,
        }
        self
    }

    pub fn inflight(mut self, max: usize) -> Self {
        self.transport.max_inflight = max;
        self
    }

    /// Sets the number of returned exact wire failures that may remain alive
    /// without reducing the configured live-connection admission ceiling.
    pub fn failures(mut self, capacity: usize) -> Self {
        self.transport.retained_failures = capacity;
        self
    }

    pub fn request_pool(mut self, slots: u32, capacity: u32) -> Self {
        self.request_slots = slots;
        self.request_capacity = capacity;
        self
    }
}

impl Plan {
    pub(super) const SEGMENTS: segments::Plan = {
        let segments = SEGMENTS as usize;
        segments::Plan {
            segments,
            chains: segments / 2,
        }
    };

    pub(super) fn from_config<F: report::Class>(
        config: Config,
        lanes: usize,
        conns: usize,
    ) -> Result<Plan, Error> {
        let Config {
            host,
            decode,
            request,
            wire,
            wire_memory: memory,
            transport: limits,
            request_slots: slots,
            request_capacity: cap,
        } = config;
        let codec = Codec::new(wire);
        let reports = F::capacity(conns, limits.retained_failures)?;
        let network = net::Plan::new(
            lanes,
            limits.max_inflight,
            limits.queue_capacity,
            codec.output_bound(),
            limits.idle_timeout,
            reports,
        )?;
        if slots == 0 {
            return Err(Error::RequestSlots);
        }
        let buffers =
            pool::Layout::new(slots as usize, cap as usize).map_err(Error::RequestLayout)?;
        let Ok(resident) = u32::try_from(buffers.bytes()) else {
            return Err(Error::RequestResidentCapacity);
        };
        let egress = egress::Config::shared(egress::Credit::new(
            egress::Entries::new(buffers.slots()),
            egress::Resident::new(resident),
        ));
        let staging = port::Plan::new(lanes, egress).map_err(Error::ConnectorCapacity)?;
        Ok(Plan {
            codec,
            decode,
            ingress: ingress::Plan::local(
                ingress::Bytes::new(memory),
                capacity::Count::new(SEGMENTS),
            ),
            staging,
            requests: request::Plan {
                buffers,
                origin: request::Origin::new(host)?,
                policy: request,
            },
            transport: network,
        })
    }
}
