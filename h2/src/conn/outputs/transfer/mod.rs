use dope::{
    core::{driver::route::Identity, io::transfer},
    manifold::{
        client::app::request,
        network::conn::egress::{NonEmpty, pair},
    },
};
use o3::{
    base::Either,
    buffer::{
        self,
        bytes::window::reserve,
        pool,
        write::{self, Init as _, Sink as _, consume},
    },
    depot::queue::group,
    mem::Return,
};
use sark_core::manifold::client::io;

use crate::block::{Initial, Response};
use crate::{
    conn::{
        machine::{ops::state, streams::Egress},
        outputs::{self, Payload, limits, payloads},
        registry,
    },
    frame::controls,
    stream,
};
use core::borrow::BorrowMut;

pub(crate) mod listener;

type Send<'d> = Either<pool::Cursor, pair::Source<Payload<'d>>>;
type Requests<'a, 't, 'd, ID> = request::Requests<'a, 't, 'd, Send<'d>, ID>;
type Submitted = Result<Result<(), request::Refusal>, io::Failure>;

#[must_use = "dropping a prepared write keeps H2 egress unchanged"]
pub struct Prepared<'a, 'd> {
    state: &'a mut state::State<Response>,
    selected: Selected<'a, 'd>,
    prefix: pool::Cursor,
}

struct Pending<'a> {
    bytes: reserve::Prefix<'a, { limits::Capacity::TERMINAL_SLACK }>,
    retained: payloads::Taken<'a>,
    head: &'a mut payloads::Mark,
    barrier: &'a mut outputs::Barrier,
}

struct Prefix<'a, 'd>(Option<(payloads::Data, group::Vacancy<'a, payloads::Shared<'d>, 1>)>);

struct Body<'a, 'd> {
    slot: group::Vacancy<'a, payloads::Shared<'d>, 1>,
    kind: payloads::Kind,
}

pub(super) struct Selected<'a, 'd> {
    pub(super) bytes: reserve::Prefix<'a, { limits::Capacity::TERMINAL_SLACK }>,
    pub(super) head: &'a mut payloads::Mark,
    pub(super) barrier: &'a mut outputs::Barrier,
    pub(super) bound: payloads::Front<'a, 'd>,
}

pub(super) struct Carried<'d> {
    pub(super) stream: stream::Key,
    pub(super) body: Payload<'d>,
    pub(super) resident: Option<usize>,
}

pub(super) enum Gathered<'d> {
    Drained,
    Joined(Carried<'d>),
    Carried(Carried<'d>),
}

pub(crate) struct Tail<'a> {
    pub(super) bytes: &'a mut reserve::raw::Ring<{ limits::Capacity::TERMINAL_SLACK }>,
    pub(super) retained: &'a usize,
    pub(super) barrier: &'a mut outputs::Barrier,
}

impl<'a, 'd> Prepared<'a, 'd> {
    pub fn try_new(
        out: Egress<'a, 'd, Response>,
        mut prefix: pool::Cursor,
    ) -> Result<Self, io::Reject> {
        out.conn.retry_resets();
        let state = &mut out.conn.state;
        let outbound = &mut out.conn.egress.outbound;
        const {
            assert!(
                size_of::<Result<Self, io::Reject>>() == size_of::<Result<Self, pool::Cursor>>()
            );
        }
        if !prefix.is_empty() {
            return Err(io::Reject::Empty(prefix));
        }
        let mut selected = Selected::new(outbound, transfer::Len::MAX);
        if selected.bytes.is_empty() && selected.bound.get().is_none() {
            return Err(io::Reject::Empty(prefix));
        }
        if let Err(cause) = outputs::raw::Prefix::copy(&mut selected, &mut prefix) {
            return Err(io::Reject::Failed {
                cause: io::Error::Capacity(cause),
                prefix,
            });
        }
        Ok(Self {
            state,
            selected,
            prefix,
        })
    }

    pub fn try_submit<ID: Identity>(self, requests: &mut Requests<'_, '_, 'd, ID>) -> Submitted {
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
            None => Prefix(None).submit(self.prefix, requests, self.state, pending),
            Some((payloads::Shared::Prefix(data), slot)) => {
                Prefix(Some((data, slot))).submit(self.prefix, requests, self.state, pending)
            }
            Some((payloads::Shared::Data { data, body }, slot)) => Body {
                slot,
                kind: payloads::Kind::Data(data),
            }
            .submit(self.prefix, body, requests, self.state, pending),
            Some((payloads::Shared::Wire { stream, mark, body }, slot)) => Body {
                slot,
                kind: payloads::Kind::Wire { stream, mark },
            }
            .submit(self.prefix, body, requests, self.state, pending),
        }
    }
}

impl<'a> Pending<'a> {
    fn commit(self) -> Tail<'a> {
        Tail::commit(self.bytes, self.head, self.retained.commit(), self.barrier)
    }
}

impl<'d> Prefix<'_, 'd> {
    fn submit<ID: Identity>(
        self,
        prefix: pool::Cursor,
        requests: &mut Requests<'_, '_, 'd, ID>,
        state: &mut state::State<Response>,
        pending: Pending<'_>,
    ) -> Submitted {
        let value = match NonEmpty::try_new(prefix) {
            Ok(value) => value,
            Err(rejected) => {
                let cause = rejected.discard();
                self.restore();
                return Err(io::Failure::Prefix(cause));
            }
        };
        Ok(requests
            .admit_with::<1, _, _>(self, value)
            .map(|(owner, ready)| {
                owner.commit(state, pending);
                ready.push();
            }))
    }

    fn restore(self) {
        if let Some((source, slot)) = self.0 {
            slot.restore(payloads::Shared::Prefix(source));
        }
    }

    fn commit(self, state: &mut state::State<Response>, pending: Pending<'_>) {
        let credit = match self.0 {
            Some((data, vacancy)) => {
                drop(vacancy);
                Some(data.credit)
            }
            None => None,
        };
        state.commit_write((credit, pending.commit()));
    }
}

impl Return for Prefix<'_, '_> {
    type Item = NonEmpty<pool::Cursor>;

    fn return_item(self, _: Self::Item) {
        self.restore();
    }
}

impl<'d> Body<'_, 'd> {
    fn submit<ID: Identity>(
        self,
        prefix: pool::Cursor,
        body: Payload<'d>,
        requests: &mut Requests<'_, '_, 'd, ID>,
        state: &mut state::State<Response>,
        pending: Pending<'_>,
    ) -> Submitted {
        let value = match pair::Source::try_new(prefix, body) {
            Ok(value) => value,
            Err(rejected) => {
                let (_, body, cause) = rejected.into_parts();
                self.restore(body);
                return Err(io::Failure::Body(cause));
            }
        };
        Ok(requests
            .admit_with::<2, _, _>(self, value)
            .map(|(owner, ready)| {
                owner.commit(state, pending);
                ready.push();
            }))
    }

    fn restore(self, body: Payload<'d>) {
        let payload = match self.kind {
            payloads::Kind::Data(data) => payloads::Shared::Data { data, body },
            payloads::Kind::Wire { stream, mark } => payloads::Shared::Wire { stream, mark, body },
        };
        self.slot.restore(payload);
    }

    fn commit(self, state: &mut state::State<Response>, pending: Pending<'_>) {
        let credit = match self.kind {
            payloads::Kind::Data(data) => Some(data.credit),
            payloads::Kind::Wire { .. } => None,
        };
        let tail = pending.commit();
        drop(self.slot);
        state.commit_write((credit, tail));
    }
}

impl<'d> Return for Body<'_, 'd> {
    type Item = NonEmpty<pair::Source<Payload<'d>>>;

    fn return_item(self, value: Self::Item) {
        self.restore(value.into_inner().into_parts().1);
    }
}

impl<'a> Tail<'a> {
    pub(super) fn commit(
        bytes: reserve::Prefix<'a, { limits::Capacity::TERMINAL_SLACK }>,
        head: &mut payloads::Mark,
        retained: &'a usize,
        barrier: &'a mut outputs::Barrier,
    ) -> Self {
        *head = head.after(bytes.len());
        Self {
            bytes: bytes.commit(),
            retained,
            barrier,
        }
    }

    pub(in crate::conn) fn flush<R: Initial>(&mut self, streams: &mut registry::raw::Streams<R>) {
        *self.barrier = streams.drain(self);
    }

    pub(in crate::conn) fn retry<R: Initial>(mut self, streams: &mut registry::raw::Streams<R>) {
        if *self.barrier == outputs::Barrier::Blocked {
            self.flush(streams);
        }
    }

    pub(in crate::conn) fn write(
        &mut self,
        reset: controls::RstStream,
    ) -> Result<(), consume::Error> {
        let limit = self.bytes.capacity();
        outputs::append(self.bytes, *self.retained, [&reset.wire_bytes()], limit)?.commit();
        Ok(())
    }
}

impl<'a, 'd> Selected<'a, 'd> {
    pub(super) fn bind(outbound: &'a mut outputs::Outbound<'d>, capacity: usize) -> Self {
        let outputs::Outbound {
            bytes,
            payloads,
            head,
            terminal_barrier: barrier,
        } = outbound;
        Self {
            bytes: reserve::Prefix::new(bytes, capacity),
            head,
            barrier,
            bound: payloads.bind_front(),
        }
    }

    fn new(outbound: &'a mut outputs::Outbound<'d>, capacity: transfer::Len) -> Self {
        let capacity = capacity.into_raw();
        let mut selected = Self::bind(outbound, capacity);
        if let Some(payload) = selected.bound.get()
            && Self::fit(
                &mut selected.bytes,
                capacity,
                payload.prefix_len(*selected.head),
                payload.data(),
            )
            .is_none()
        {
            selected.bound.defer();
        }
        selected
    }

    pub(super) fn fit<'frame>(
        bytes: &mut reserve::Prefix<'_, { limits::Capacity::TERMINAL_SLACK }>,
        capacity: usize,
        pending: usize,
        data: Option<&'frame payloads::Data>,
    ) -> Option<&'frame [u8]> {
        if pending > bytes.len() {
            return None;
        }
        bytes.truncate(pending);
        let frame = data.map_or(&[][..], |data| data.header.as_ref());
        (frame.len() <= capacity - pending).then_some(frame)
    }
}

pub(in crate::conn) fn take_write<'d, R: Initial>(
    outbound: &mut outputs::Outbound<'d>,
    state: &mut state::State<R>,
    write: &mut [u8],
) -> Result<io::Output<Payload<'d>>, io::Error> {
    let mut out = write::raw::Slice::new(write);
    let carried = loop {
        match gather(outbound, state, &mut out).map_err(io::Error::Capacity)? {
            Gathered::Drained => break None,
            Gathered::Joined(joined) => drop(joined),
            Gathered::Carried(carried) => break Some(carried),
        }
    };
    let prefix = out.len();
    Ok(match carried {
        None => io::Output::Buffered(prefix),
        Some(Carried { body, .. }) => io::Output::Split {
            prefix_len: prefix,
            body,
        },
    })
}

pub(super) fn gather<'d, R: Initial, L: BorrowMut<N>, N: buffer::raw::Length>(
    outbound: &mut outputs::Outbound<'d>,
    state: &mut state::State<R>,
    out: &mut write::raw::Slice<'_, L, N>,
) -> Result<Gathered<'d>, consume::Error> {
    loop {
        let (stream, resident, body) = {
            let capacity = transfer::Len::prefix(out.remaining(), transfer::Len::MAX);
            let selected = Selected::new(outbound, capacity);
            out.try_init(outputs::raw::Prefix::selected(&selected))?;
            let Selected {
                bytes,
                head,
                barrier,
                bound,
            } = selected;
            let (payload, retained) = bound.take();
            let pending = Pending {
                bytes,
                retained,
                head,
                barrier,
            };
            match payload {
                None => {
                    state.commit_write((None, pending.commit()));
                    return Ok(Gathered::Drained);
                }
                Some((payloads::Shared::Prefix(data), slot)) => {
                    let tail = pending.commit();
                    drop(slot);
                    state.commit_write((Some(data.credit), tail));
                    continue;
                }
                Some((payloads::Shared::Data { data, body }, slot)) => {
                    let tail = pending.commit();
                    drop(slot);
                    let stream = data.credit.stream();
                    let resident = data.resident;
                    state.commit_write((Some(data.credit), tail));
                    (stream, Some(resident), body)
                }
                Some((payloads::Shared::Wire { stream, body, .. }, slot)) => {
                    let tail = pending.commit();
                    drop(slot);
                    state.commit_write((None, tail));
                    (stream, None, body)
                }
            }
        };
        let carried = Carried {
            stream,
            body,
            resident,
        };
        if outbound.len() == 0 || carried.body.len().get() > out.remaining() {
            return Ok(Gathered::Carried(carried));
        }
        for part in &carried.body {
            out.write_slice(part)?;
        }
        return Ok(Gathered::Joined(carried));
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
