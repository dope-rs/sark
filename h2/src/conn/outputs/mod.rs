use crate::block::Initial;
use core::convert::Infallible;
use dope::manifold::network::{
    conn::egress::exec,
    listener::conn::{Bundle, Ctx},
};
use dope::net::link::egress::data::Content;
use dynamic::{hash, mode, plan};
use o3::{
    buffer::{
        self,
        bytes::window::reserve,
        pool::{self, owners},
        segments::{self, scatter},
        storage::inline,
        write::consume,
    },
    depot::{capacity::Count, queue::group::capacity},
};
use sark_core::http::{payload::compress::dynamic, preface::CLIENT};
use sark_core::route::fault;

use crate::conn::{self, build, event, machine::ops::state::Flow};

pub mod headers;
pub(crate) mod limits;
pub(crate) mod payloads;
pub mod transfer;
pub(crate) mod wire;
use crate::{
    Endpoint, flow,
    frame::{self, controls, layout, numbers, payload},
    stream,
};

type Writer<'a, 'w, 'd, ID, W, B, K, G> =
    Ctx<'a, 'w, 'd, Bundle<'d, ID, W, B, K, exec::Guaranteed<G>>>;
type Payload<'d> = segments::raw::Data<'d, (), Infallible>;
type Pair<'a, 's, const C: usize = 0> =
    reserve::Pair<'a, 's, { limits::Capacity::TERMINAL_SLACK }, { frame::HEADER_LEN }, C>;

pub(crate) trait Carry<'d>: From<Payload<'d>> {}

impl<'d> Carry<'d> for scatter::raw::Retained<'d, (), Infallible> {}
impl<'d, S, L> Carry<'d> for Content<'d, S, L> where owners::Plain<L>: buffer::raw::Backing {}

pub enum Full {
    Append(consume::Error),
    Barrier,
    Payloads(fault::Full<()>),
    Bytes(fault::Full),
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub(in crate::conn) enum Barrier {
    Open,
    Blocked,
}

const _: () = {
    assert!(core::mem::size_of::<Barrier>() == core::mem::size_of::<bool>());
    assert!(core::mem::align_of::<Barrier>() == core::mem::align_of::<bool>());
};

pub(crate) struct Egress<'d> {
    pub(crate) outbound: Outbound<'d>,
    pub(crate) headers: headers::Encoder,
}

impl Egress<'_> {
    pub(in crate::conn) fn retire<E: event::Evidence>(
        &mut self,
        id: stream::Id,
        flow: &mut Flow,
        output: &mut Option<E::Retired>,
    ) {
        if matches!(self.headers.pending(), Some(key) if key.id() == id) {
            self.headers.abandon();
        }
        self.outbound.payloads.retire::<E>(id, flow, output);
    }
}

pub(crate) struct Outbound<'d> {
    pub(in crate::conn) bytes: reserve::Ring<{ limits::Capacity::TERMINAL_SLACK }>,
    pub(in crate::conn) payloads: payloads::Ledger<'d>,
    pub(in crate::conn) head: payloads::Mark,
    terminal_barrier: Barrier,
}

const _: () = {
    use core::mem::size_of;

    use o3::depot::queue::group;

    assert!(
        size_of::<Outbound<'static>>()
            == size_of::<(
                reserve::Ring<{ limits::Capacity::TERMINAL_SLACK }>,
                group::Ledger<payloads::Shared<'static>, 1>,
                usize,
                usize,
                usize,
                usize,
                payloads::Mark,
                Barrier,
            )>()
    );
};

impl Egress<'_> {
    pub(crate) fn try_new<R: Initial>(
        initial: limits::Initial<R>,
        payloads: Count,
        table: plan::Plan<mode::Direct>,
        block: limits::Block,
        wire: pool::Layout,
        seed: hash::Seed,
    ) -> Result<Self, build::Egress> {
        let outbound = Outbound::try_new(initial, payloads).map_err(build::Egress::Outbound)?;
        Ok(Self {
            outbound,
            headers: headers::Encoder::try_new(table, block, wire, seed)
                .map_err(build::Egress::Headers)?,
        })
    }
}

impl Outbound<'_> {
    pub(crate) fn try_new<R: Initial>(
        initial: limits::Initial<R>,
        payloads: Count,
    ) -> Result<Self, build::Outbound> {
        let (capacity, settings, target) = initial.into_parts();
        let mut outbound = Self {
            bytes: reserve::Ring::try_new(capacity.storage()).map_err(build::Outbound::Buffer)?,
            payloads: payloads::Ledger::try_new(capacity::Count::new(payloads))
                .map_err(build::Outbound::Payloads)?,
            head: payloads::Mark::ZERO,
            terminal_barrier: Barrier::Open,
        };
        outbound
            .initialize::<R>(settings, target)
            .map_err(build::Outbound::Initial)?;
        Ok(outbound)
    }

    pub(in crate::conn) fn drain(&mut self, bytes: usize) {
        let limit = self.front_prefix();
        let read = reserve::Prefix::new(&mut self.bytes, bytes.min(limit));
        self.head = self.head.after(read.len());
        read.commit();
    }

    pub(crate) fn len(&self) -> usize {
        self.bytes.len() + self.payloads.bytes()
    }

    pub(in crate::conn) fn tail(&mut self) -> transfer::Tail<'_> {
        transfer::Tail {
            bytes: &mut self.bytes,
            retained: &self.payloads.bytes,
            barrier: &mut self.terminal_barrier,
        }
    }

    pub(in crate::conn) fn front_prefix(&self) -> usize {
        match self.payloads.front_prefix(self.head) {
            Some(prefix) => prefix,
            None => self.bytes.len(),
        }
    }

    fn room(&self, incoming: usize) -> Result<usize, Full> {
        if matches!(self.terminal_barrier, Barrier::Blocked) {
            return Err(Full::Barrier);
        }
        if let Some(used) = self.payloads.at_limit() {
            return Err(Full::Payloads(fault::Full::slots(used)));
        }
        self.space(incoming)
    }

    pub(in crate::conn) fn data_room(&self) -> Option<usize> {
        self.room(frame::HEADER_LEN).ok()
    }

    fn space(&self, incoming: usize) -> Result<usize, Full> {
        let used = self.len();
        let limit = self.limit();
        limit
            .checked_sub(used)
            .and_then(|room| room.checked_sub(incoming))
            .ok_or(Full::Bytes(fault::Full {
                used,
                added: incoming,
                limit,
            }))
    }

    pub(crate) fn check(&self) -> Result<(), Full> {
        self.space(0)?;
        Ok(())
    }

    pub(in crate::conn) fn paired<'a, 's>(
        &'a mut self,
        slices: [&'s [u8]; 2],
    ) -> Option<Pair<'a, 's>> {
        self.bytes.try_pair(withheld(self)?, slices)
    }

    pub(in crate::conn) fn inline<'a, 's, const B: usize>(
        &'a mut self,
        source: &'s mut inline::Prefix<B, 1>,
    ) -> Option<Pair<'a, 's, 1>> {
        self.bytes.try_inline(withheld(self)?, source)
    }

    pub(crate) fn try_append<'a, 'source, const N: usize>(
        &'a mut self,
        slices: [&'source [u8]; N],
    ) -> Result<reserve::Append<'a, 'source, { limits::Capacity::TERMINAL_SLACK }, N>, Full> {
        if matches!(self.terminal_barrier, Barrier::Blocked) {
            return Err(Full::Barrier);
        }
        let limit = self.limit();
        append(&mut self.bytes, self.payloads.bytes(), slices, limit).map_err(Full::Append)
    }

    pub(in crate::conn) fn limit(&self) -> usize {
        self.bytes.capacity() - limits::Capacity::RESET_SLACK
    }

    fn initialize<R: Initial>(
        &mut self,
        settings: inline::Bytes<42>,
        target: flow::Target,
    ) -> Result<(), consume::Error> {
        use layout::Header;
        use numbers::{Flags, Type};

        let header = Header {
            length: numbers::Length::from_wire(0, 0, settings.len() as u8),
            kind: Type::Settings,
            flags: Flags(0),
            stream_id: stream::Id::CONNECTION,
        }
        .wire_bytes();
        let window = target.increment().map(|step| {
            payload::WindowUpdate {
                stream_id: stream::Id::CONNECTION,
                increment: step,
            }
            .wire_bytes()
        });
        let preface: &[u8] = match crate::Endpoint::of::<R>() {
            Endpoint::Client => CLIENT,
            Endpoint::Server => &[],
        };
        let window = match window.as_ref() {
            Some(window) => window.as_slice(),
            None => &[],
        };
        let slices = [preface, &header, settings.as_ref(), window];
        let limit = self.limit();
        reserve::Append::try_new(&mut self.bytes, slices, limit)?.commit();
        Ok(())
    }

    pub(crate) fn data_control(
        &mut self,
        stream: stream::Nonzero,
        conn_up: Option<numbers::Increment>,
        peer_up: Option<numbers::Increment>,
        reset: Option<numbers::ErrorCode>,
    ) -> Result<(), conn::Error> {
        let update = |id, step: Option<numbers::Increment>| {
            step.map(|step| {
                payload::WindowUpdate {
                    stream_id: id,
                    increment: step,
                }
                .wire_bytes()
            })
        };
        let global = update(stream::Id::CONNECTION, conn_up);
        let peer = update(stream.get(), peer_up);
        let bytes;
        let reset = match reset {
            Some(error) => {
                bytes = controls::RstStream::from_stream(stream, error).wire_bytes();
                bytes.as_slice()
            }
            None => &[],
        };
        let global = match global.as_ref() {
            Some(wire) => wire.as_slice(),
            None => &[],
        };
        let peer = match peer.as_ref() {
            Some(wire) => wire.as_slice(),
            None => &[],
        };
        let added = global.len() + peer.len() + reset.len();
        if added == 0 {
            return Ok(());
        }
        self.try_append([global, peer, reset])?.commit();
        Ok(())
    }

    pub(crate) fn reset(
        &mut self,
        id: stream::Id,
        error: numbers::ErrorCode,
    ) -> Result<(), conn::Error> {
        let reset = controls::RstStream::new(id, error).ok_or(conn::Error::ParseError(
            numbers::ParseError::Stream {
                kind: numbers::Type::RstStream,
                actual: id,
            },
        ))?;
        self.tail()
            .write(reset)
            .map_err(conn::Error::OutputAppend)?;
        self.check().map_err(conn::Error::from)
    }
}

fn withheld(out: &Outbound<'_>) -> Option<usize> {
    if matches!(out.terminal_barrier, Barrier::Blocked) {
        return None;
    }
    Some(out.payloads.bytes() + limits::Capacity::RESET_SLACK)
}

fn append<'a, 'source, const N: usize>(
    bytes: &'a mut reserve::Ring<{ limits::Capacity::TERMINAL_SLACK }>,
    retained: usize,
    slices: [&'source [u8]; N],
    limit: usize,
) -> Result<reserve::Append<'a, 'source, { limits::Capacity::TERMINAL_SLACK }, N>, consume::Error> {
    consume::Error::check(retained, limit)?;
    reserve::Append::try_new(bytes, slices, limit - retained)
}
