//! Validated allocation and execution plans.
use std::marker;

use dope_quic::wire::stream::Id;
use o3::{
    buffer::{pool, segments},
    depot::{
        capacity,
        heap::packed,
        map,
        queue::{
            group::{
                self,
                capacity::{Count, Error},
            },
            ring,
        },
    },
};
use sark_core::manifold::lane::limits::Bound;
use sark_http::{
    field::metadata::{
        block,
        section::{rules, storage::Writer},
    },
    payload::compress::dynamic::{hash, plan},
};

use crate::{
    conn,
    conn::{
        blocked, event,
        io::{
            Control,
            ingress::{stream::table, wait},
            write,
            write::budget,
        },
        options::{self, Cause, Resource},
        output,
    },
    frame,
    qpack::{decoder, decoder::state::State, encoder, ledger},
};

#[derive(Clone)]
pub(super) struct Protocol {
    pub(super) settings: frame::Settings,
    pub(super) max_frame_bytes: usize,
}

#[derive(Clone)]
pub(super) struct Streams {
    pub(super) table: map::Plan,
    pub(super) ready: map::Plan,
}

#[derive(Clone)]
pub(super) struct Ingress {
    pub(super) event_capacity: capacity::Count,
    pub(super) retained_bytes: usize,
    pub(super) segment_capacity: usize,
}

#[derive(Clone)]
pub(super) struct Egress {
    pub(super) write_capacity: Count<2>,
    regular_writes: usize,
    pub(super) wire_bytes: usize,
    pub(super) resident_bytes: usize,
}

#[derive(Clone)]
pub(super) struct Qpack {
    pub(super) encoder_sections: packed::Plan<ledger::Id>,
    pub(super) tables: plan::Plans,
    pub(super) blocked: map::Plan,
    pub(super) receive_credit_capacity: capacity::Count,
    pub(super) max_field_section_bytes: usize,
    pub(super) field_pool: pool::Layout,
}

#[derive(Clone)]
pub struct Config {
    pub(super) protocol: Protocol,
    pub(super) streams: Streams,
    pub(super) ingress: Ingress,
    pub(super) egress: Egress,
    pub(super) qpack: Qpack,
}

impl Config {
    pub fn new(options: options::Config) -> Result<Self, options::Error> {
        let options::Config {
            protocol,
            streams,
            ingress,
            egress,
            qpack,
        } = options;
        Bound::try_required([
            (Resource::Frame, protocol.max_frame_bytes),
            (Resource::Stream, streams.capacity),
            (Resource::Event, ingress.event_capacity),
            (Resource::Write, egress.write_capacity),
            (Resource::QpackSection, qpack.encoder.section_capacity),
            (Resource::InboundByte, ingress.retained_bytes),
            (Resource::InboundSegment, ingress.retained_segments),
            (Resource::OutboundByte, egress.wire_bytes),
            (Resource::OutboundResidentByte, egress.resident_bytes),
        ])?;
        for (resource, actual) in [
            (Resource::Write, egress.write_capacity),
            (Resource::OutboundByte, egress.wire_bytes),
            (Resource::OutboundResidentByte, egress.resident_bytes),
        ] {
            Bound::try_minimum(resource, actual, 2)?;
        }
        if qpack.decoder.blocked_streams > streams.capacity {
            return Err(options::Error::Exceeds {
                resource: Resource::BlockedStream,
                actual: qpack.decoder.blocked_streams,
                limit: Resource::Stream,
                maximum: streams.capacity,
            });
        }
        let encode = qpack.encoder.table_bytes;
        let decode = qpack.decoder.table_bytes;
        let decoder = Resource::QpackDecoderTable.wire(decode)?;
        let blocked = Resource::BlockedStream.wire(qpack.decoder.blocked_streams)?;
        let fields = Resource::FieldSection.wire(ingress.field_section_bytes)?;
        let settings =
            frame::Settings::new(decoder, Some(fields), blocked, protocol.extended_connect);
        let table = Bound::try_map(Resource::Stream, streams.capacity)?;
        let slots = table.capacity().get() + <Control<'_, '_>>::STREAMS;
        let ready = Bound::try_map(Resource::ReadyStream, slots)?;
        Resource::ReadyStream.layout::<Id>(slots)?;
        let writes = Count::try_from(egress.write_capacity).map_err(|error| {
            let bound = match error {
                Error::Domain(inner) => Cause::Depot(inner),
                error @ Error::Tagged { .. } => Cause::Group(error),
            };
            Resource::Write.capacity(egress.write_capacity, bound)
        })?;
        Resource::Write.layout::<output::Write<'_>>(egress.write_capacity)?;
        let events = Bound::try_count(Resource::Event, ingress.event_capacity)?;
        Resource::Event.layout::<event::Event<'_>>(events.get())?;
        let segments = Bound::try_mul(Resource::InboundSegment, ingress.retained_segments, 2)?;
        u32::try_from(segments)
            .map_err(|error| Resource::InboundSegment.capacity(segments, Cause::Integer(error)))?;
        let sections = packed::Plan::try_new(qpack.encoder.section_capacity)?;
        let blocked = Bound::try_map(Resource::BlockedStream, qpack.decoder.blocked_streams)?;
        let credits = Bound::try_count(Resource::ReceiveCredit, blocked.capacity().get() + 1)?;
        Resource::ReceiveCredit.layout::<(Id, usize)>(credits.get())?;
        let tables = plan::Plans::new(encode, decode).map_err(options::Error::Tables)?;
        let slots = decoder::Decoder::DEFAULT_FIELD_BLOCKS;
        let capacity = ingress.field_section_bytes.max(1);
        let fields = pool::Layout::new(slots, capacity).map_err(|error| options::Error::Pool {
            slots,
            capacity,
            error,
        })?;
        Ok(Self {
            protocol: Protocol {
                settings,
                max_frame_bytes: protocol.max_frame_bytes,
            },
            streams: Streams { table, ready },
            ingress: Ingress {
                event_capacity: events,
                retained_bytes: ingress.retained_bytes,
                segment_capacity: segments,
            },
            egress: Egress {
                write_capacity: writes,
                regular_writes: write::regular_limit(writes.get(), 64),
                wire_bytes: egress.wire_bytes,
                resident_bytes: egress.resident_bytes,
            },
            qpack: Qpack {
                encoder_sections: sections,
                tables,
                blocked,
                receive_credit_capacity: credits,
                max_field_section_bytes: ingress.field_section_bytes,
                field_pool: fields,
            },
        })
    }

    pub fn settings(&self) -> &frame::Settings {
        &self.protocol.settings
    }

    pub(crate) fn set_connect(&mut self) {
        self.protocol.settings.enable();
    }

    pub(crate) const fn stream_plan(&self) -> map::Plan {
        self.streams.table
    }

    pub(crate) const fn write_limit(&self) -> usize {
        self.egress.regular_writes
    }

    pub(crate) const fn windows(&self) -> (usize, usize) {
        (self.ingress.retained_bytes, self.protocol.max_frame_bytes)
    }

    pub(crate) const fn ready_plan(&self) -> map::Plan {
        self.streams.ready
    }

    pub const fn footprint(&self) -> plan::Footprint {
        self.qpack.tables.footprint()
    }

    pub fn build<'d, P, A, H>(self) -> Result<conn::Connection<'d, P, A, H>, options::Error>
    where
        P: rules::Policy,
        A: rules::Push,
        H: block::Initial,
    {
        let seed = hash::Seed::try_acquire().map_err(options::Error::Entropy)?;
        self.build_seeded(seed)
    }

    /// Builds from an owning driver's already acquired entropy.
    pub fn build_seeded<'d, P, A, H>(
        self,
        seed: hash::Seed,
    ) -> Result<conn::Connection<'d, P, A, H>, options::Error>
    where
        P: rules::Policy,
        A: rules::Push,
        H: block::Initial,
    {
        let Self {
            protocol,
            streams,
            ingress,
            egress,
            qpack,
        } = self;
        let table = table::Table::try_new(streams.ready, streams.table.capacity())?;
        let blocked = blocked::Blocked::try_new(qpack.blocked)?;
        let fields =
            Writer::<P::Block>::try_layout(qpack.field_pool, qpack.max_field_section_bytes)
                .map_err(|(capacity, error)| options::Error::Pool {
                    slots: qpack.field_pool.slots() as usize,
                    capacity,
                    error,
                })?;
        let state = conn::QpackState {
            qpack_encoder: encoder::State::try_plan(
                qpack.tables.encoder(),
                qpack.encoder_sections,
                seed,
            )?,
            pending_encoder: None,
            qpack_decoder: decoder::Decoder::try_plans(
                qpack.max_field_section_bytes,
                qpack.tables.decoder(),
                fields,
            )?,
            feedback: State::new(),
            blocked,
        };
        let session = conn::SessionState::new(
            streams.table,
            if H::REQUEST {
                egress.resident_bytes
            } else {
                ingress.retained_bytes
            },
        );
        let waiters = wait::Table::try_new(streams.ready)?;
        let credits = ring::Fifo::try_new(qpack.receive_credit_capacity)?;
        let events = ring::Fifo::try_new(ingress.event_capacity)?;
        let writes =
            group::Ledger::try_new(egress.write_capacity).map_err(options::Error::Queue)?;
        let segments = segments::raw::Header::try_new(segments::Plan {
            segments: ingress.segment_capacity,
            chains: ingress.segment_capacity / 2,
        })?;
        Ok(conn::Connection {
            settings: conn::Settings {
                local_settings: protocol.settings,
                peer_settings: None,
                max_frame_size: protocol.max_frame_bytes,
            },
            qpack: state,
            session,
            streams: table,
            ingress: conn::IngressState {
                waiters,
                receive_credits: credits,
                events,
                cancellations: 0,
                budget: conn::ByteBudget::new(ingress.retained_bytes),
                segments,
                data_credit: conn::CreditMode::Open,
            },
            queues: write::Queues {
                writes,
                regular_write_limit: egress.regular_writes,
                write_budget: budget::WriteBudget::new(egress.wire_bytes, egress.resident_bytes),
            },
            validation: marker::PhantomData,
        })
    }
}
