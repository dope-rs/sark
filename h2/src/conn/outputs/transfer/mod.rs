use dope::{
    core::io::transfer,
    manifold::network::conn::egress::{NonEmpty, pair, reserve::demand},
};
use o3::{
    buffer::{
        bytes::window::reserve,
        pool,
        write::{self, Sink, consume},
    },
    depot::queue::group,
    mem::{Lease, Return},
};
use sark_core::manifold::client::io;

use crate::{
    ClientRole,
    conn::{
        machine::ops::state,
        outputs::{self, Payload, limits, payloads},
    },
    frame::{controls, numbers},
    stream,
};

pub(crate) mod listener;

#[must_use = "dropping a prepared write keeps H2 egress unchanged"]
pub struct Prepared<'a, 'd> {
    state: &'a mut state::State<ClientRole>,
    selected: Selected<'a, 'd>,
    prefix: pool::Cursor,
}

struct Pending<'a> {
    bytes: reserve::Prefix<'a, { limits::Capacity::TERMINAL_SLACK }>,
    retained: payloads::Taken<'a>,
    head: &'a mut payloads::Mark,
    barrier: &'a mut outputs::Barrier,
}

pub struct Prefix<'a, 'd> {
    state: &'a mut state::State<ClientRole>,
    pending: Pending<'a>,
    source: Option<(payloads::Data, group::Vacancy<'a, payloads::Shared<'d>, 1>)>,
}

pub struct Body<'a, 'd> {
    state: &'a mut state::State<ClientRole>,
    pending: Pending<'a>,
    slot: group::Vacancy<'a, payloads::Shared<'d>, 1>,
    kind: payloads::Kind,
}

struct Selected<'a, 'd> {
    bytes: reserve::Prefix<'a, { limits::Capacity::TERMINAL_SLACK }>,
    head: &'a mut payloads::Mark,
    barrier: &'a mut outputs::Barrier,
    bound: payloads::Front<'a, 'd>,
}

pub(crate) struct Tail<'a> {
    bytes: &'a mut reserve::raw::Ring<{ limits::Capacity::TERMINAL_SLACK }>,
    retained: &'a usize,
    barrier: &'a mut outputs::Barrier,
}

impl<'a, 'd> Prepared<'a, 'd> {
    pub(in crate::conn) fn new(
        state: &'a mut state::State<ClientRole>,
        outbound: &'a mut outputs::Outbound<'d>,
        mut prefix: pool::Cursor,
    ) -> Result<Self, io::Reject> {
        const {
            assert!(
                size_of::<Result<Self, io::Reject>>() == size_of::<Result<Self, pool::Cursor>>()
            );
        }
        if !prefix.is_empty() {
            return Err(io::Reject::Empty(prefix));
        }
        let (mut selected, head) =
            Selected::new(outbound, demand::Prefix::<{ payloads::MAX_PREFIX }>::FULL);
        if head.len().is_zero()
            && matches!(
                selected.bound.get(),
                None | Some(payloads::Shared::Prefix(_))
            )
        {
            return Err(io::Reject::Empty(prefix));
        }
        let sources = selected.slices();
        if let Err(cause) = Sink::write_slices(&mut prefix, sources) {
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
        }
        Ok(Self {
            state,
            selected,
            prefix,
        })
    }

    pub fn try_bind(self) -> Result<io::Offer<Prefix<'a, 'd>, Body<'a, 'd>>, io::Failure> {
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
                state: self.state,
                pending,
                source: None,
            }
            .bind(self.prefix),
            Some((payloads::Shared::Prefix(data), slot)) => Prefix {
                state: self.state,
                pending,
                source: Some((data, slot)),
            }
            .bind(self.prefix),
            Some((payloads::Shared::Data { data, body }, slot)) => Body {
                state: self.state,
                pending,
                slot,
                kind: payloads::Kind::Data(data),
            }
            .bind(self.prefix, body),
            Some((payloads::Shared::Wire { stream, mark, body }, slot)) => Body {
                state: self.state,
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
    fn bind(self, prefix: pool::Cursor) -> Result<io::Offer<Self, Body<'a, 'd>>, io::Failure> {
        match NonEmpty::try_new(prefix) {
            Ok(value) => Ok(io::Offer::Prefix(Lease::open(self, value))),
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

    pub fn commit(self) {
        let credit = match self.source {
            Some((data, vacancy)) => {
                drop(vacancy);
                Some(data.credit)
            }
            None => None,
        };
        self.state.commit_write((credit, self.pending.commit()));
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
        body: Payload<'d>,
    ) -> Result<io::Offer<Prefix<'a, 'd>, Self>, io::Failure> {
        match pair::Source::try_new(prefix, body) {
            Ok(value) => Ok(io::Offer::Body(Lease::open(self, value))),
            Err(rejected) => {
                let (_, body, cause) = rejected.into_parts();
                self.restore(body);
                Err(io::Failure::Body(cause))
            }
        }
    }

    fn restore(self, body: Payload<'d>) {
        let payload = match self.kind {
            payloads::Kind::Data(data) => payloads::Shared::Data { data, body },
            payloads::Kind::Wire { stream, mark } => payloads::Shared::Wire { stream, mark, body },
        };
        self.slot.restore(payload);
    }

    pub fn commit(self) {
        let credit = match self.kind {
            payloads::Kind::Data(data) => Some(data.credit),
            payloads::Kind::Wire { .. } => None,
        };
        let tail = self.pending.commit();
        drop(self.slot);
        self.state.commit_write((credit, tail));
    }
}

impl<'d> Return for Body<'_, 'd> {
    type Item = NonEmpty<pair::Source<Payload<'d>>>;

    fn return_item(self, value: Self::Item) {
        self.restore(value.into_inner().into_parts().1);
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
    fn new<const PREFIX: usize>(
        outbound: &'a mut outputs::Outbound<'d>,
        capacity: demand::Prefix<PREFIX>,
    ) -> (Self, demand::Prefix<PREFIX>) {
        let outputs::Outbound {
            bytes,
            payloads,
            head,
            terminal_barrier: barrier,
        } = outbound;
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
            Self {
                bytes,
                head,
                barrier,
                bound,
            },
            prefix,
        )
    }

    fn slices(&self) -> [&[u8]; 4] {
        let (first, second) = self.bytes.as_slices();
        let (header, inline) = match self.bound.get() {
            Some(payloads::Shared::Prefix(data) | payloads::Shared::Data { data, .. }) => {
                (data.header.as_slice(), data.inline.as_slice())
            }
            Some(payloads::Shared::Wire { .. }) | None => (&[][..], &[][..]),
        };
        [first, second, header, inline]
    }
}

pub(in crate::conn) fn take_write<'d, R: crate::Role>(
    outbound: &mut outputs::Outbound<'d>,
    state: &mut state::State<R>,
    write: &mut [u8],
) -> Result<io::Output<Payload<'d>>, io::Error> {
    let capacity = transfer::Len::prefix(write.len(), transfer::Len::MAX);
    let capacity = demand::Prefix::<{ payloads::MAX_PREFIX }>::FULL.min(capacity);
    let (selected, prefix) = Selected::new(outbound, capacity);
    let prefix = prefix.len().into_raw();
    let sources = selected.slices();
    Sink::write_slices(&mut write::raw::Slice::new(write), sources).map_err(io::Error::Capacity)?;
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
