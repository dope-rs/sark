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
        bytes::window::reserve,
        pool,
        write::{self, Init as _, consume},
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
    },
    frame::{controls, numbers},
    stream,
};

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

pub(crate) struct Tail<'a> {
    bytes: &'a mut reserve::raw::Ring<{ limits::Capacity::TERMINAL_SLACK }>,
    retained: &'a usize,
    barrier: &'a mut outputs::Barrier,
}

impl<'a, 'd> Prepared<'a, 'd> {
    pub fn try_new(
        out: Egress<'a, 'd, Response>,
        mut prefix: pool::Cursor,
    ) -> Result<Self, io::Reject> {
        out.conn.flush();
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
        let mut spare = prefix.spare();
        if let Err(cause) = spare.try_init(selected.prefix()) {
            selected.bytes.truncate(spare.remaining());
            if selected.bytes.is_empty() {
                return Err(io::Reject::Failed {
                    cause: io::Error::Capacity(cause),
                    prefix,
                });
            }
            selected.bound.defer();
            let (first, second) = selected.bytes.as_slices();
            for part in [first, second].into_iter().filter(|part| !part.is_empty()) {
                spare.write(part);
            }
        }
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
}

impl outputs::Reset for Tail<'_> {
    fn write(
        &mut self,
        stream: stream::Key,
        error: numbers::ErrorCode,
    ) -> Result<(), outputs::Full> {
        let limit = self.bytes.capacity();
        let wire = controls::RstStream::from_stream(stream.id, error).wire_bytes();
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

impl<'a, 'd> Selected<'a, 'd> {
    pub(super) fn new(outbound: &'a mut outputs::Outbound<'d>, capacity: transfer::Len) -> Self {
        let outputs::Outbound {
            bytes,
            payloads,
            head,
            terminal_barrier: barrier,
        } = outbound;
        let mut bytes = reserve::Prefix::new(bytes, capacity.into_raw());
        let mut bound = payloads.bind_front();
        if let Some(payload) = bound.get() {
            let pending = payload.prefix_len(*head);
            bytes.truncate(pending);
            if bytes.len() != pending
                || payload.data().is_some_and(|data| {
                    data.header.as_ref().len() > capacity.into_raw() - bytes.len()
                })
            {
                bound.defer();
            }
        }
        Self {
            bytes,
            head,
            barrier,
            bound,
        }
    }

    fn prefix(&self) -> outputs::raw::Prefix<'_, '_> {
        outputs::raw::Prefix::new(
            &self.bytes,
            self.bound.get().and_then(payloads::Shared::data),
        )
    }
}

pub(in crate::conn) fn take_write<'d, R: Initial>(
    outbound: &mut outputs::Outbound<'d>,
    state: &mut state::State<R>,
    write: &mut [u8],
) -> Result<io::Output<Payload<'d>>, io::Error> {
    use o3::buffer::raw::Initializer;

    let capacity = transfer::Len::prefix(write.len(), transfer::Len::MAX);
    let selected = Selected::new(outbound, capacity);
    let header = selected.prefix();
    let prefix = header.len();
    write::raw::Slice::new(write)
        .try_init(header)
        .map_err(io::Error::Capacity)?;
    let Selected {
        bytes, head, bound, ..
    } = selected;
    *head = head.after(bytes.len());
    let payload = bound.remove();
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
