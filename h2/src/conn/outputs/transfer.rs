use std::{convert::Infallible, mem::MaybeUninit, ptr};

use dope::{
    core::{
        driver::{self, route::Identity},
        io::transfer,
    },
    manifold::network::{
        conn::egress::{NonEmpty, exec, pair, reserve::demand},
        listener::conn,
        wire,
    },
    net::link::egress::{Geometry, Resident, data, load},
};
use o3::{
    buffer::{
        bytes::window::reserve,
        hold, pool,
        resident::{self, bound::Bound},
        segments,
        storage::Shared,
        write::{self, Sink, consume},
    },
    mem::{self, Return},
};
use sark_core::{
    life::{exchange, owners},
    manifold::client::io,
};
use sark_http::{
    field::metadata::section::rules,
    owner::{self, cause},
};

use crate::{
    conn::{
        event,
        machine::{self, ops::state},
        outputs,
        outputs::{limits, payloads},
    },
    flow,
    frame::{controls, numbers},
    server::{
        runtime::output::{End, Failure, Progress},
        task::Transport,
    },
    stream,
};

pub(crate) struct Transfer<'a, 'd> {
    outbound: &'a mut outputs::Outbound<'d>,
}

pub(crate) struct Pooled<'a, 'd> {
    selected: Selected<'a, 'd>,
    prefix: pool::Cursor,
}

pub(crate) enum Offer<'a, 'd> {
    Prefix {
        value: NonEmpty<pool::Cursor>,
        owner: Prefix<'a, 'd>,
    },
    Body {
        value: NonEmpty<pair::Source<segments::raw::Data<'d, (), Infallible>>>,
        owner: Body<'a, 'd>,
    },
}

struct Pending<'a> {
    bytes: reserve::Prefix<'a, { limits::Capacity::TERMINAL_SLACK }>,
    retained: payloads::Taken<'a>,
    head: &'a mut payloads::Mark,
    barrier: &'a mut outputs::Barrier,
}

pub(crate) struct Prefix<'a, 'd> {
    pending: Pending<'a>,
    source: Option<payloads::Restorable<'a, 'd, payloads::Data>>,
}

pub(crate) struct Body<'a, 'd> {
    pending: Pending<'a>,
    slot: payloads::Vacancy<'a, 'd>,
    kind: payloads::Kind,
}

struct Selected<'a, 'd> {
    bytes: reserve::Prefix<'a, { limits::Capacity::TERMINAL_SLACK }>,
    head: &'a mut payloads::Mark,
    barrier: &'a mut outputs::Barrier,
    bound: payloads::Front<'a, 'd>,
}

pub(crate) struct Tail<'a> {
    bytes: &'a mut reserve::Ring<{ limits::Capacity::TERMINAL_SLACK }>,
    retained: &'a usize,
    barrier: &'a mut outputs::Barrier,
}

impl<'a, 'd> Pooled<'a, 'd> {
    fn new(mut selected: Selected<'a, 'd>, mut prefix: pool::Cursor) -> Result<Self, io::Reject> {
        const {
            assert!(
                size_of::<Result<Self, io::Reject>>() == size_of::<Result<Self, pool::Cursor>>()
            );
        }
        let sources = selected.slices();
        let cause = match Sink::write_slices(&mut prefix, sources) {
            Ok(()) => return Ok(Self { selected, prefix }),
            Err(error) => error,
        };
        let [first, second, _, _] = sources;
        let written = prefix.write(first) + prefix.write(second);
        selected.bytes.truncate(written);
        selected.bound.defer();
        if written == 0 {
            return Err(io::Reject::Failed {
                cause: io::Error::Capacity(cause),
                prefix,
            });
        }
        Ok(Self { selected, prefix })
    }

    pub(crate) fn try_bind(self) -> Result<Offer<'a, 'd>, io::Failure> {
        let Selected {
            bytes,
            head,
            barrier,
            bound,
        } = self.selected;
        let (payload, retained) = bound.take();
        let pending = Pending {
            bytes,
            retained,
            head,
            barrier,
        };
        match payload {
            None => Prefix {
                pending,
                source: None,
            }
            .bind(self.prefix),
            Some((payloads::Shared::Prefix(data), slot)) => Prefix {
                pending,
                source: Some((data, slot)),
            }
            .bind(self.prefix),
            Some((payloads::Shared::Data { data, body }, slot)) => Body {
                pending,
                slot,
                kind: payloads::Kind::Data(data),
            }
            .bind(self.prefix, body),
            Some((payloads::Shared::Wire { stream, mark, body }, slot)) => Body {
                pending,
                slot,
                kind: payloads::Kind::Wire { stream, mark },
            }
            .bind(self.prefix, body),
        }
    }
}

impl<'a> Pending<'a> {
    fn commit(self) -> Tail<'a> {
        let retained = self.retained.commit();
        *self.head = self.head.after(self.bytes.len());
        Tail {
            bytes: self.bytes.commit(),
            retained,
            barrier: self.barrier,
        }
    }
}

impl<'a, 'd> Prefix<'a, 'd> {
    fn bind(self, prefix: pool::Cursor) -> Result<Offer<'a, 'd>, io::Failure> {
        match NonEmpty::try_new(prefix) {
            Ok(value) => Ok(Offer::Prefix { value, owner: self }),
            Err(rejected) => {
                let cause = rejected.discard();
                self.restore();
                Err(io::Failure::Prefix(cause))
            }
        }
    }

    fn restore(self) {
        if let Some((source, slot)) = self.source {
            slot.restore(payloads::Shared::Prefix(source));
        }
    }

    pub(crate) fn commit(self) -> (Option<flow::Reserved>, Tail<'a>) {
        let credit = self.source.map(|(source, _)| source.credit);
        (credit, self.pending.commit())
    }
}

impl Return for Prefix<'_, '_> {
    type Item = NonEmpty<pool::Cursor>;

    fn return_item(self, _: Self::Item) {
        self.restore();
    }
}

impl<'a, 'd> Body<'a, 'd> {
    fn bind(
        self,
        prefix: pool::Cursor,
        body: segments::raw::Data<'d, (), Infallible>,
    ) -> Result<Offer<'a, 'd>, io::Failure> {
        match pair::Source::try_new(prefix, body) {
            Ok(value) => Ok(Offer::Body { value, owner: self }),
            Err(rejected) => {
                let (_, body, cause) = rejected.into_parts();
                self.restore(body);
                Err(io::Failure::Body(cause))
            }
        }
    }

    fn restore(self, body: segments::raw::Data<'d, (), Infallible>) {
        let payload = match self.kind {
            payloads::Kind::Data(data) => payloads::Shared::Data { data, body },
            payloads::Kind::Wire { stream, mark } => payloads::Shared::Wire { stream, mark, body },
        };
        self.slot.restore(payload);
    }

    pub(crate) fn commit(self) -> (Option<flow::Reserved>, Tail<'a>) {
        let Self { pending, kind, .. } = self;
        let credit = match kind {
            payloads::Kind::Data(data) => Some(data.credit),
            payloads::Kind::Wire { .. } => None,
        };
        (credit, pending.commit())
    }
}

impl<'d> Return for Body<'_, 'd> {
    type Item = NonEmpty<pair::Source<segments::raw::Data<'d, (), Infallible>>>;

    fn return_item(self, value: Self::Item) {
        self.restore(value.into_inner().into_parts().1);
    }
}

impl<'a, 'd> Selected<'a, 'd> {
    fn slices(&self) -> [&[u8]; 4] {
        let (first, second) = self.bytes.as_slices();
        let (header, inline) = match self.bound.get() {
            Some(payloads::Shared::Prefix(data) | payloads::Shared::Data { data, .. }) => {
                (data.header.as_slice(), data.inline.as_slice())
            }
            Some(payloads::Shared::Wire { .. }) => (&[][..], &[][..]),
            None => (&[][..], &[][..]),
        };
        [first, second, header, inline]
    }
}

impl outputs::Reset for Tail<'_> {
    fn write(
        &mut self,
        stream: stream::Key,
        error: numbers::ErrorCode,
    ) -> Result<(), outputs::Full> {
        let limit = self.bytes.capacity();
        let wire = controls::RstStream::from_stream(stream.nonzero(), error).wire_bytes();
        consume::Error::check(*self.retained, limit).map_err(outputs::Full::Append)?;
        reserve::Append::try_new(self.bytes, [&wire], limit - *self.retained)
            .map_err(outputs::Full::Append)?
            .commit();
        Ok(())
    }

    fn set_barrier(&mut self, barrier: outputs::Barrier) {
        *self.barrier = barrier;
    }
}

impl<'a, 'd> Transfer<'a, 'd> {
    pub(super) fn new(outbound: &'a mut outputs::Outbound<'d>) -> Self {
        Self { outbound }
    }
    pub(crate) fn drain(&mut self, bytes: usize) {
        let limit = self.outbound.front_prefix();
        let read = reserve::Prefix::new(&mut self.outbound.bytes, bytes.min(limit));
        self.outbound.head = self.outbound.head.after(read.len());
        read.commit();
    }

    pub(crate) fn bind_write(self, prefix: pool::Cursor) -> Result<Pooled<'a, 'd>, io::Reject> {
        if !prefix.is_empty() {
            return Err(io::Reject::Empty(prefix));
        }
        let (selected, head) = self.select(demand::Prefix::<{ payloads::MAX_PREFIX }>::FULL);
        let empty = selected
            .bound
            .get()
            .is_none_or(|payload| payload.body_len() == 0);
        if head.len().is_zero() && empty {
            return Err(io::Reject::Empty(prefix));
        }
        Pooled::new(selected, prefix)
    }

    fn select<const PREFIX: usize>(
        self,
        capacity: demand::Prefix<PREFIX>,
    ) -> (Selected<'a, 'd>, demand::Prefix<PREFIX>) {
        let outputs::Outbound {
            bytes,
            payloads,
            head,
            terminal_barrier: barrier,
        } = self.outbound;
        let mut bytes = reserve::Prefix::new(bytes, capacity.len().into_raw());
        let mut bound = payloads.bind_front();
        let prefix = match bound.get() {
            None => capacity.min(transfer::Len::prefix(bytes.len(), transfer::Len::MAX)),
            Some(payload) => {
                let pending = payload.prefix_len(*head);
                bytes.truncate(pending);
                let leading = capacity.min(transfer::Len::prefix(bytes.len(), transfer::Len::MAX));
                if leading.len().into_raw() != pending {
                    bound.defer();
                    leading
                } else {
                    match leading.len().checked_add(payload.head_len()) {
                        Ok(prefix) if capacity.len().is_at_least(prefix) => capacity.min(prefix),
                        Ok(_) | Err(_) => {
                            bound.defer();
                            leading
                        }
                    }
                }
            }
        };
        (
            Selected {
                bytes,
                head,
                barrier,
                bound,
            },
            prefix,
        )
    }

    pub(crate) fn take_write<R: crate::Role>(
        &mut self,
        state: &mut state::State<R>,
        write: &mut [u8],
    ) -> Result<io::Output<segments::raw::Data<'d, (), Infallible>>, io::Error> {
        let transfer = Transfer::new(&mut *self.outbound);
        let capacity = transfer::Len::prefix(write.len(), transfer::Len::MAX);
        let capacity = demand::Prefix::<{ payloads::MAX_PREFIX }>::FULL.min(capacity);
        let (selected, prefix) = transfer.select(capacity);
        let prefix = prefix.len().into_raw();
        let sources = selected.slices();
        Sink::write_slices(&mut write::raw::Slice::new(write), sources)
            .map_err(io::Error::Capacity)?;
        let Selected {
            bytes, head, bound, ..
        } = selected;
        *head = head.after(bytes.len());
        let (payload, _) = bound.remove();
        bytes.commit();
        let body = match payload {
            None => return Ok(io::Output::Buffered(prefix)),
            Some(payloads::Shared::Prefix(data)) => {
                state.accept_write(data.credit);
                return Ok(io::Output::Buffered(prefix));
            }
            Some(payloads::Shared::Data { data, body }) => {
                state.accept_write(data.credit);
                body
            }
            Some(payloads::Shared::Wire { body, .. }) => body,
        };
        Ok(io::Output::Split {
            prefix_len: prefix,
            body,
        })
    }
}

const _: () = {
    use core::mem::size_of;

    type Bytes<'a> = reserve::Prefix<'a, { limits::Capacity::TERMINAL_SLACK }>;
    type Front<'a> = payloads::Front<'a, 'a>;
    assert!(
        size_of::<Selected<'static, 'static>>()
            == size_of::<(
                Bytes<'_>,
                &mut payloads::Mark,
                &mut outputs::Barrier,
                Front<'_>
            )>()
    );
    assert!(
        size_of::<Pending<'static>>()
            == size_of::<(
                Bytes<'_>,
                payloads::Taken<'_>,
                &mut payloads::Mark,
                &mut outputs::Barrier
            )>()
    );
};

pub(crate) fn finish<'d, ID: Identity, W, F, E, B, G, M>(
    carrier: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    conn: &mut conn::Ctx<'_, '_, 'd, ID, W, B, M::Tag, exec::Guaranteed<G>>,
    driver: &mut driver::Local<'d>,
    end: End,
    mode: &mut M,
) -> Result<Progress, (Failure, Progress)>
where
    W: wire::Spec + 'd,
    F: rules::Policy,
    E: event::Evidence,
    B: data::raw::Payload<'d>,
    segments::raw::Data<'d, (), Infallible>: mem::raw::Convert<B>,
    G: Bound,
    M: Transport<'d, ID>,
{
    use dope::manifold::network::listener::conn::write::{self, body, error::Admission};

    let owner = conn.id();
    let mut progress = Progress::Blocked;
    'flush: loop {
        if !carrier.transfer().has_write() {
            if matches!(end, End::Close) {
                conn.close_after();
            }
            return Ok(progress);
        }
        let failure = 'admit: {
            let mut storage = MaybeUninit::uninit();
            let mut native = match write::raw::Output::try_new(conn, driver, &mut storage) {
                Ok(native) => native,
                Err(Admission::Deferred(_) | Admission::Closed) => {
                    return Ok(progress);
                }
                Err(Admission::Rejected(cause)) => {
                    break 'admit Failure::Capacity(cause);
                }
            };
            let failure = 'prepare: {
                let protocol = &mut *carrier;
                let (selected, prefix) = protocol
                    .egress
                    .outbound
                    .transfer()
                    .select(demand::Prefix::<{ write::HEADER_CAPACITY }>::FULL);
                let Selected {
                    bytes,
                    head,
                    barrier,
                    bound,
                } = selected;
                let payloads::Front {
                    slot,
                    bytes: retained,
                    resident,
                } = bound;
                let cause = match slot {
                    None => {
                        let Some(total) = prefix.len().nonzero() else {
                            write::raw::Output::finish(native, write::End::Open);
                            return Ok(progress);
                        };
                        let drained = bytes.total() + *retained == total.widen().get();
                        let (first, second) = bytes.as_slices();
                        if let Err(cause) =
                            native
                                .get_mut()
                                .header()
                                .write_slices([first, second, &[], &[]])
                        {
                            break 'prepare Failure::Prefix(cause);
                        }
                        *head = head.after(bytes.len());
                        let mut tail = Tail {
                            bytes: bytes.commit(),
                            retained,
                            barrier,
                        };
                        let end = match (&end, drained) {
                            (End::Close, true) => write::End::Close,
                            (End::Close, false) | (End::Keep, _) => write::End::Open,
                        };
                        protocol.state.flush_resets(&mut tail);
                        write::raw::Output::finish(native, end);
                        progress = Progress::Committed;
                        continue 'flush;
                    }
                    Some(front) => match front.get() {
                        payloads::Shared::Prefix(data) => {
                            let total = prefix.len().into_raw();
                            let drained = bytes.total() + *retained == total;
                            let (first, second) = bytes.as_slices();
                            if let Err(cause) = native.get_mut().header().write_slices([
                                first,
                                second,
                                data.header.as_slice(),
                                data.inline.as_slice(),
                            ]) {
                                break 'prepare Failure::Prefix(cause);
                            }
                            *head = head.after(bytes.len());
                            let mut front = front.unlink();
                            let value =
                                ptr::from_mut(front.get_mut()).cast::<payloads::DataSlot<'d>>();
                            // SAFETY: the unlinked Prefix slot owns this initialized credit until forget.
                            let credit = unsafe { ptr::addr_of!((*value).data.credit).read() };
                            front.forget();
                            payloads::Taken {
                                bytes: &mut *retained,
                                resident: &mut *resident,
                                charge: total - bytes.len(),
                                retained: 0,
                            }
                            .commit();
                            let mut tail = Tail {
                                bytes: bytes.commit(),
                                retained,
                                barrier,
                            };
                            let end = match (&end, drained) {
                                (End::Close, true) => write::End::Close,
                                (End::Close, false) | (End::Keep, _) => write::End::Open,
                            };
                            protocol.state.accept_write(credit);
                            protocol.state.flush_resets(&mut tail);
                            write::raw::Output::finish(native, end);
                            progress = Progress::Committed;
                            continue 'flush;
                        }
                        payloads::Shared::Data { data, body } => {
                            let wire = match transfer::NonZero::try_from(body.len()) {
                                Ok(wire) => wire,
                                Err(cause) => {
                                    break 'prepare Failure::Input(io::Error::Body(
                                        load::Error::Transfer(cause),
                                    ));
                                }
                            };
                            let held = match Resident::try_from(data::raw::Payload::resident_bytes(
                                body,
                            )) {
                                Ok(resident) => resident,
                                Err(cause) => {
                                    break 'prepare Failure::Input(io::Error::Body(
                                        load::Error::Resident(cause),
                                    ));
                                }
                            };
                            let geometry = Geometry::new(wire, held);
                            let total = match wire.checked_add(prefix.len()) {
                                Ok(total) => total,
                                Err(cause) => {
                                    break 'prepare Failure::Input(io::Error::Overflow(cause));
                                }
                            };
                            let drained = bytes.total() + *retained == total.widen().get();
                            let (first, second) = bytes.as_slices();
                            if let Err(cause) = native.get_mut().header().write_slices([
                                first,
                                second,
                                data.header.as_slice(),
                                data.inline.as_slice(),
                            ]) {
                                break 'prepare Failure::Prefix(cause);
                            }
                            *head = head.after(bytes.len());
                            let mut front = front.unlink();
                            let value =
                                ptr::from_mut(front.get_mut()).cast::<payloads::DataSlot<'d>>();
                            let (credit, body) = unsafe {
                                (
                                    ptr::addr_of!((*value).data.credit).read(),
                                    ptr::addr_of!((*value).body).read(),
                                )
                            };
                            front.forget();
                            payloads::Taken {
                                bytes: &mut *retained,
                                resident: &mut *resident,
                                charge: total.widen().get() - bytes.len(),
                                retained: geometry.resident().into_raw(),
                            }
                            .commit();
                            let mut tail = Tail {
                                bytes: bytes.commit(),
                                retained,
                                barrier,
                            };
                            let end = match (&end, drained) {
                                (End::Close, true) => write::End::Close,
                                (End::Close, false) | (End::Keep, _) => write::End::Open,
                            };
                            let stream = credit.stream();
                            protocol.state.accept_write(credit);
                            protocol.state.flush_resets(&mut tail);
                            let charge = if M::ENABLED {
                                body.charge()
                            } else {
                                hold::Charge::default()
                            };
                            let tag = stream.into();
                            // SAFETY: geometry and total describe this body and its initialized prefix.
                            let result = unsafe {
                                write::raw::Output::try_commit(
                                    native, body, geometry, total, tag, end,
                                )
                            };
                            progress = Progress::Committed;
                            match result {
                                Ok(()) => {
                                    if M::ENABLED {
                                        owners::Projection::new(mode).apply(owner::Effect::new(
                                            exchange::Id::new(owner, stream),
                                            charge,
                                            owner::Change::Handoff,
                                        ));
                                    }
                                    continue 'flush;
                                }
                                Err(cause) => {
                                    if M::ENABLED {
                                        owners::Projection::new(mode).apply(owner::Effect::new(
                                            exchange::Id::new(owner, stream),
                                            charge,
                                            owner::Change::StagingReleased(cause::Staging::Closed),
                                        ));
                                    }
                                    cause
                                }
                            }
                        }
                        payloads::Shared::Wire { body, .. } => {
                            let wire = match transfer::NonZero::try_from(body.len()) {
                                Ok(wire) => wire,
                                Err(cause) => {
                                    break 'prepare Failure::Input(io::Error::Body(
                                        load::Error::Transfer(cause),
                                    ));
                                }
                            };
                            let held = match Resident::try_from(data::raw::Payload::resident_bytes(
                                body,
                            )) {
                                Ok(resident) => resident,
                                Err(cause) => {
                                    break 'prepare Failure::Input(io::Error::Body(
                                        load::Error::Resident(cause),
                                    ));
                                }
                            };
                            let geometry = Geometry::new(wire, held);
                            let total = match wire.checked_add(prefix.len()) {
                                Ok(total) => total,
                                Err(cause) => {
                                    break 'prepare Failure::Input(io::Error::Overflow(cause));
                                }
                            };
                            let drained = bytes.total() + *retained == total.widen().get();
                            let (first, second) = bytes.as_slices();
                            if let Err(cause) =
                                native
                                    .get_mut()
                                    .header()
                                    .write_slices([first, second, &[], &[]])
                            {
                                break 'prepare Failure::Prefix(cause);
                            }
                            *head = head.after(bytes.len());
                            let mut front = front.unlink();
                            let value =
                                ptr::from_mut(front.get_mut()).cast::<payloads::WireSlot<'d>>();
                            let (stream, body) = unsafe {
                                (
                                    ptr::addr_of!((*value).stream).read(),
                                    ptr::addr_of!((*value).body).read(),
                                )
                            };
                            front.forget();
                            payloads::Taken {
                                bytes: &mut *retained,
                                resident: &mut *resident,
                                charge: total.widen().get() - bytes.len(),
                                retained: 0,
                            }
                            .commit();
                            let mut tail = Tail {
                                bytes: bytes.commit(),
                                retained,
                                barrier,
                            };
                            let end = match (&end, drained) {
                                (End::Close, true) => write::End::Close,
                                (End::Close, false) | (End::Keep, _) => write::End::Open,
                            };
                            protocol.state.flush_resets(&mut tail);
                            let result = unsafe {
                                write::raw::Output::try_commit(
                                    native,
                                    body,
                                    geometry,
                                    total,
                                    stream.into(),
                                    end,
                                )
                            };
                            progress = Progress::Committed;
                            match result {
                                Ok(()) => continue 'flush,
                                Err(cause) => cause,
                            }
                        }
                    },
                };
                match cause {
                    body::Failure::Mismatch(cause) => {
                        conn.close_after();
                        return Err((Failure::Mismatch(cause), progress));
                    }
                    cause => conn.reject(conn::Failure::Write(cause)),
                }
                return Ok(progress);
            };
            drop(native);
            failure
        };
        conn.close_after();
        return Err((failure, progress));
    }
}
