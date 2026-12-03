use std::{marker, num::NonZero};

use dope::core::random;
use sark_core::life::session;

use dynamic::plan;
use o3::{
    buffer::{
        pool, resident, segments,
        segments::queue,
        storage::{self, inline},
    },
    depot::{capacity::Count, map},
};
use sark_http::{
    field::metadata::{block, section::rules},
    payload::compress::dynamic::{self, hash},
};

use crate::{
    Endpoint,
    conn::{
        self, event,
        ingress::{self, input},
        machine::{self, ops::state},
        outputs::{self, limits},
        registry,
    },
    flow,
    frame::numbers,
};

pub mod capacity;
mod error;
mod field;
pub mod payload;

pub use error::Error;
pub use field::Field;

pub(crate) const DEFAULT_MAX_HEADER_LIST_SIZE: u32 = 16_384;
/// Maximum retained ingress bytes used by the default connection plan.
#[doc(hidden)]
pub const DEFAULT_INBOUND_CAPACITY: usize = 1 << 20;
pub(super) const DEFAULT_OUTBOUND_CAPACITY: usize = 1 << 20;
pub(super) const DEFAULT_EVENT_CAPACITY: usize = 1 << 13;
pub(super) const DEFAULT_DATA_EVENTS: NonZero<usize> = NonZero::<usize>::MIN.saturating_add(63);
pub(super) const DEFAULT_HEADER_EVENTS: NonZero<usize> = NonZero::<usize>::MIN.saturating_add(63);
const DEFAULT_INGRESS_SEGMENTS: usize = DEFAULT_DATA_EVENTS.get() + DEFAULT_HEADER_EVENTS.get() + 1;
const DEFAULT_RETAINED_SEGMENTS: usize = DEFAULT_DATA_EVENTS.get() + DEFAULT_INGRESS_SEGMENTS - 1;
pub const DEFAULT_HPACK_ENCODER_CAPACITY: u32 = 4096;
pub(crate) const DEFAULT_STREAM_CAPACITY: usize = 256;
const DEFAULT_STREAM_RECV_WINDOW: u32 = 4 << 20;
const DEFAULT_RECV_WINDOW: u32 = 16 << 20;

#[derive(Copy, Clone, PartialEq, Eq)]
#[repr(u8)]
pub enum Push {
    Disabled,
    Enabled,
}

const _: () = {
    assert!(core::mem::size_of::<Push>() == core::mem::size_of::<bool>());
    assert!(core::mem::align_of::<Push>() == core::mem::align_of::<bool>());
};

#[derive(Copy, Clone, PartialEq, Eq)]
pub struct Settings {
    pub header_table_size: u32,
    pub enable_push: Push,
    pub max_concurrent_streams: Option<u32>,
    pub initial_window_size: u32,
    pub max_frame_size: numbers::Limit,
    pub max_header_list_size: Option<u32>,
    pub enable_connect_protocol: block::Connect,
}

impl Settings {
    pub const DEFAULT: Self = Self {
        header_table_size: crate::hpack::INITIAL_TABLE_SIZE,
        enable_push: Push::Enabled,
        max_concurrent_streams: None,
        initial_window_size: 65_535,
        max_frame_size: numbers::Limit::DEFAULT,
        max_header_list_size: None,
        enable_connect_protocol: block::Connect::Disabled,
    };

    pub fn apply(&mut self, id: numbers::SettingId, value: u32) -> Result<(), conn::Error> {
        use crate::conn::Error;
        match id {
            numbers::SettingId::HeaderTableSize => {
                self.header_table_size = value;
            }
            numbers::SettingId::EnablePush => match value {
                0 => self.enable_push = Push::Disabled,
                1 => self.enable_push = Push::Enabled,
                _ => return Err(Error::Setting { id, value }),
            },
            numbers::SettingId::MaxConcurrentStreams => {
                self.max_concurrent_streams = Some(value);
            }
            numbers::SettingId::InitialWindowSize => {
                if value > 0x7fff_ffff {
                    return Err(Error::Setting { id, value });
                }
                self.initial_window_size = value;
            }
            numbers::SettingId::MaxFrameSize => {
                self.max_frame_size =
                    numbers::Limit::new(value).ok_or(Error::Setting { id, value })?;
            }
            numbers::SettingId::MaxHeaderListSize => {
                self.max_header_list_size = Some(value);
            }
            numbers::SettingId::EnableConnectProtocol => match value {
                0 => self.enable_connect_protocol = block::Connect::Disabled,
                1 => self.enable_connect_protocol = block::Connect::Enabled,
                _ => return Err(Error::Setting { id, value }),
            },
        }
        Ok(())
    }

    fn wire<R: crate::Role>(&self) -> inline::Bytes<42> {
        let mut bytes = inline::Bytes::from([0; 42]);
        let params = [
            Some(Self::param(
                numbers::SettingId::HeaderTableSize,
                self.header_table_size,
            )),
            match crate::Endpoint::of::<R>() {
                Endpoint::Client => Some(Self::param(
                    numbers::SettingId::EnablePush,
                    match self.enable_push {
                        Push::Disabled => 0,
                        Push::Enabled => 1,
                    },
                )),
                Endpoint::Server => None,
            },
            self.max_concurrent_streams
                .map(|value| Self::param(numbers::SettingId::MaxConcurrentStreams, value)),
            Some(Self::param(
                numbers::SettingId::InitialWindowSize,
                self.initial_window_size,
            )),
            Some(Self::param(
                numbers::SettingId::MaxFrameSize,
                self.max_frame_size.into_u32(),
            )),
            self.max_header_list_size
                .map(|value| Self::param(numbers::SettingId::MaxHeaderListSize, value)),
            match self.enable_connect_protocol {
                block::Connect::Disabled => None,
                block::Connect::Enabled => {
                    Some(Self::param(numbers::SettingId::EnableConnectProtocol, 1))
                }
            },
        ];
        let mut length = 0;
        for (slot, param) in bytes
            .backing_mut()
            .as_chunks_mut::<6>()
            .0
            .iter_mut()
            .zip(params.into_iter().flatten())
        {
            slot.copy_from_slice(&param);
            length += 6;
        }
        bytes.truncate(length);
        bytes
    }

    fn param(id: numbers::SettingId, value: u32) -> [u8; 6] {
        let id = (id as u16).to_be_bytes();
        let value = value.to_be_bytes();
        [id[0], id[1], value[0], value[1], value[2], value[3]]
    }
}

impl Default for Settings {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[derive(Copy, Clone, PartialEq, Eq)]
pub struct Config {
    pub local_settings: Settings,
    pub hpack_encoder: capacity::Encoder,
    pub recv_window_target: u32,
    pub stream_capacity: usize,
    pub event_capacity: usize,
    pub payload_capacity: capacity::Payload,
    pub inbound_capacity: usize,
    pub outbound_capacity: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            local_settings: Settings {
                initial_window_size: DEFAULT_STREAM_RECV_WINDOW,
                ..Settings::DEFAULT
            },
            hpack_encoder: capacity::Encoder::default(),
            recv_window_target: DEFAULT_RECV_WINDOW,
            stream_capacity: DEFAULT_STREAM_CAPACITY,
            event_capacity: DEFAULT_EVENT_CAPACITY,
            payload_capacity: capacity::Payload::default(),
            inbound_capacity: DEFAULT_INBOUND_CAPACITY,
            outbound_capacity: DEFAULT_OUTBOUND_CAPACITY,
        }
    }
}

#[derive(Clone, Copy)]
pub struct Validated<R: crate::Role> {
    pub(super) local: Settings,
    pub(super) recv_window_target: flow::Target,
    pub(super) streams: map::Plan,
    pub(super) egress: limits::Initial<R>,
    pub(super) hpack: plan::Plans,
    pub(super) buffers: BufferPlans,
    pub(super) marker: marker::PhantomData<fn() -> R>,
}

#[derive(Clone, Copy)]
pub(super) struct BufferPlans {
    pub(super) retention: input::Plan,
    pub(super) header_plan: pool::Layout,
    pub(super) inbound_header_list_cap: usize,
    pub(super) outbound_headers: limits::Block,
    pub(super) header_wire: pool::Layout,
    pub(super) ingress: queue::Capacity,
    pub(super) event_capacity: NonZero<u32>,
}

impl<R: crate::Role> Validated<R> {
    pub fn open<'d, F, C, A, E>(self) -> Result<machine::Connection<'d, R, F, C, A, E>, conn::Build>
    where
        F: rules::Policy,
        C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
        A: rules::Push,
        E: event::Evidence,
    {
        let seed = random::Seed::acquire().map_err(conn::Build::Entropy)?;
        self.open_seeded(hash::Seed::new(&seed))
    }

    pub fn open_seeded<'d, F, C, A, E>(
        self,
        seed: hash::Seed,
    ) -> Result<machine::Connection<'d, R, F, C, A, E>, conn::Build>
    where
        F: rules::Policy,
        C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
        A: rules::Push,
        E: event::Evidence,
    {
        self.build(seed, ingress::PrefacePhase::for_role::<R>())
    }

    pub(super) fn build<'d, F, C, A, E>(
        &self,
        seed: hash::Seed,
        preface: ingress::PrefacePhase,
    ) -> Result<machine::Connection<'d, R, F, C, A, E>, conn::Build>
    where
        F: rules::Policy,
        C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
        A: rules::Push,
        E: event::Evidence,
    {
        use conn::Build;

        let Self {
            local,
            recv_window_target: _,
            streams,
            egress,
            hpack,
            buffers,
            marker: _,
        } = *self;
        let streams = registry::raw::Streams::try_new(streams).map_err(Build::Streams)?;
        Ok(machine::Connection {
            ingress: ingress::Ingress::try_new(ingress::Config {
                capacity: buffers.ingress,
                event_capacity: buffers.event_capacity,
                retention: buffers.retention,
                headers: ingress::Fields {
                    plan: buffers.header_plan,
                    decoder: hpack.decoder(),
                    cap: buffers.inbound_header_list_cap,
                    connect: local.enable_connect_protocol,
                },
                preface,
            })
            .map_err(Build::Ingress)?,
            egress: outputs::Egress::try_new::<R>(
                egress,
                buffers.ingress.segments(),
                hpack.encoder(),
                buffers.outbound_headers,
                buffers.header_wire,
                seed,
            )
            .map_err(Build::Egress)?,
            state: state::State::new(self, streams),
            push: marker::PhantomData,
        })
    }

    pub fn new(config: Config) -> Result<Self, Error> {
        let Config {
            local_settings: local,
            hpack_encoder: encoder,
            recv_window_target: recv,
            stream_capacity: stream,
            event_capacity: events,
            payload_capacity: payload,
            inbound_capacity: inbound,
            outbound_capacity: outbound,
        } = config;
        let capacity::Encoder {
            table: hpack,
            header_list: list,
        } = encoder;
        let data = payload.data();
        let headers = payload.headers();
        for (field, cap) in [
            (Field::Stream, stream),
            (Field::Hpack, list),
            (Field::Inbound, inbound),
        ] {
            if cap == 0 {
                return Err(Error::ZeroCapacity(field));
            }
        }
        let egress = limits::Capacity::new(outbound)?;
        let streams = map::Plan::new(stream).map_err(Error::StreamCapacity)?;
        let count = streams.capacity();
        let events = Count::try_from(events).map_err(Error::EventCapacity)?;
        let events = events.nonzero().ok_or(Error::ZeroCapacity(Field::Event))?;
        if local.initial_window_size > flow::Window::MAX as u32 {
            return Err(Error::InitialWindowOverflow {
                actual: local.initial_window_size,
                max: flow::Window::MAX as u32,
            });
        }
        let recv = flow::Target::new(recv).ok_or(Error::ReceiveWindowOverflow {
            actual: recv,
            max: flow::Window::MAX as u32,
        })?;
        let mut local = local;
        match crate::Endpoint::of::<R>() {
            Endpoint::Server => local.enable_push = Push::Disabled,
            Endpoint::Client => {}
        }
        local.max_concurrent_streams = Some(match local.max_concurrent_streams {
            Some(limit) => limit.min(count.raw()),
            None => count.raw(),
        });
        let recv_cap = match local.max_header_list_size {
            Some(limit) => limit as usize,
            None => DEFAULT_MAX_HEADER_LIST_SIZE as usize,
        };
        let (block, wire) = limits::Capacity::wire(list)?;
        let slots = egress.slots(wire);
        let wire = pool::Layout::new(slots, wire.bytes())?;
        local.max_header_list_size = Some(recv_cap as u32);
        let egress = limits::Initial::new(egress, local.wire::<R>(), recv)?;
        let decoder = local
            .header_table_size
            .max(Settings::DEFAULT.header_table_size);
        let hpack = plan::Plans::new(hpack as usize, decoder as usize).map_err(Error::HpackPlan)?;
        let permits = pool::Width::<1>::new(data)?;
        let fields = pool::Layout::new(headers, recv_cap)?;
        let chunks = data + headers + 1;
        let ingress = queue::Capacity::new(
            Count::try_from(inbound).map_err(Error::IngressCount)?,
            Count::try_from(chunks).map_err(Error::IngressCount)?,
        );
        let retained = Count::try_from(payload.segments()).map_err(Error::RetentionCount)?;
        Ok(Self {
            local,
            recv_window_target: recv,
            streams,
            egress,
            hpack,
            buffers: BufferPlans {
                retention: input::Plan {
                    permits,
                    segments: segments::Plan {
                        segments: retained.get(),
                        chains: retained.get() / 2,
                    },
                },
                header_plan: fields,
                inbound_header_list_cap: recv_cap,
                outbound_headers: block,
                header_wire: wire,
                ingress,
                event_capacity: events,
            },
            marker: marker::PhantomData,
        })
    }

    /// Exact byte capacity admitted for the connection's input queue.
    #[doc(hidden)]
    pub const fn input_cap(&self) -> usize {
        self.buffers.ingress.bytes().get()
    }

    /// Maximum concurrent streams provisioned in the machine tables.
    #[doc(hidden)]
    pub const fn stream_count(&self) -> Count {
        self.streams.capacity()
    }

    /// Exact heap footprint reserved for the HPACK tables.
    #[doc(hidden)]
    pub const fn hpack_foot(&self) -> plan::Footprint {
        self.hpack.footprint()
    }

    /// Maximum number of DATA owners the connection can publish at once.
    #[doc(hidden)]
    pub fn data_events(&self) -> Count {
        Count::new(pool::Layout::from(self.buffers.retention.permits).slots())
    }
}
