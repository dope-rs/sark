use dope::{
    core::{driver::route::Identity, io::transfer},
    manifold::{client::app::request, network::conn::egress::NonEmpty},
    net::link::egress::data::pair,
};
use o3::{
    base::Either,
    buffer::{
        self,
        bytes::window::reserve,
        hold, pool,
        write::{self, Sink as _, consume},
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
        registry::states,
    },
    frame::controls,
};
use core::{borrow::BorrowMut, mem::MaybeUninit};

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

struct Selected<'a, 'd> {
    bytes: reserve::Prefix<'a, { limits::Capacity::TERMINAL_SLACK }>,
    head: &'a mut payloads::Mark,
    barrier: &'a mut outputs::Barrier,
    bound: payloads::Front<'a, 'd>,
}

pub(super) struct Carried<'d> {
    pub(super) stream: crate::Key,
    pub(super) body: Payload<'d>,
    data: bool,
}

pub(super) enum Gathered<'d> {
    Drained,
    Joined(Option<(Carried<'d>, hold::Charge)>),
    Carried(Carried<'d>),
}

impl Carried<'_> {
    fn withdraw(&self, ledger: &mut payloads::Ledger<'_>) -> Option<hold::Charge> {
        if !self.data {
            return None;
        }
        let charge = *self.body.write_charge(&mut MaybeUninit::uninit());
        ledger.unstage(charge);
        Some(charge)
    }
}

pub(crate) struct Tail<'a> {
    pub(super) bytes: &'a mut reserve::Ring<{ limits::Capacity::TERMINAL_SLACK }>,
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
        if !prefix.is_empty() || outbound.len() == 0 {
            return Err(io::Reject::Empty(prefix));
        }
        let mut spare = prefix.spare();
        let selected = match Selected::try_copy::<true>(outbound, spare.remaining(), &mut spare) {
            Ok(selected) => selected,
            Err(cause) => {
                return Err(io::Reject::Failed {
                    cause: io::Error::Capacity(cause),
                    prefix,
                });
            }
        };
        write::Commit::commit(spare);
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
        let (payload, retained) = bound.take::<true>();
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
        let value = match NonEmpty::try_pair(prefix, body) {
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

    pub(in crate::conn) fn flush(&mut self, resets: states::Resets<'_>) {
        *self.barrier = resets.drain(self);
    }

    pub(in crate::conn) fn retry<R: Initial>(mut self, streams: &mut states::Streams<R>) {
        if *self.barrier == outputs::Barrier::Blocked {
            self.flush(streams.resets());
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
    fn try_copy<const FRESH: bool>(
        outbound: &'a mut outputs::Outbound<'d>,
        room: usize,
        out: &mut impl write::Sink<Error = consume::Error>,
    ) -> Result<Self, consume::Error> {
        let outputs::Outbound {
            bytes,
            payloads,
            head,
            terminal_barrier: barrier,
        } = outbound;
        let capacity = transfer::Len::prefix(room, transfer::Len::MAX).into_raw();
        let mut bytes = reserve::Prefix::new(bytes, capacity);
        let mut bound = payloads.bind_front();
        let mut frame: &[u8] = &[];
        let mut defer = false;
        if let Some(payload) = bound.get() {
            let (len, data) = payload.prefix(*head);
            bytes.truncate(len);
            if bytes.len() != len {
                defer = true;
            } else if let Some(data) = data {
                let header = data.header.as_ref();
                if header.len() <= capacity - len || FRESH && len == 0 {
                    frame = header;
                } else {
                    defer = true;
                }
            }
        }
        let (first, second) = bytes.as_slices();
        out.write_slices([first, second, frame])?;
        if defer {
            bound.defer();
        }
        Ok(Self {
            bytes,
            head,
            barrier,
            bound,
        })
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
            Gathered::Carried(carried) => {
                let _ = carried.withdraw(&mut outbound.payloads);
                break Some(carried);
            }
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
        let (stream, data, body) = {
            let selected = Selected::try_copy::<false>(outbound, out.remaining(), out)?;
            let Selected {
                bytes,
                head,
                barrier,
                bound,
            } = selected;
            let (payload, retained) = bound.take::<false>();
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
                    state.commit_write((Some(data.credit), tail));
                    (stream, true, body)
                }
                Some((payloads::Shared::Wire { stream, body, .. }, slot)) => {
                    let tail = pending.commit();
                    drop(slot);
                    state.commit_write((None, tail));
                    (stream, false, body)
                }
            }
        };
        let carried = Carried { stream, body, data };
        if outbound.len() == 0 || carried.body.len().get() > out.remaining() {
            return Ok(Gathered::Carried(carried));
        }
        let charge = carried.withdraw(&mut outbound.payloads);
        for part in &carried.body {
            out.write_slice(part)?;
        }
        return Ok(Gathered::Joined(charge.map(|charge| (carried, charge))));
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
