use dope::{
    core::io::transfer,
    manifold::network::connection::egress::{NonEmpty, pair, reserve::demand},
};
use o3::{
    buffer::{bytes::window::reserve, pool, segments, write, write::consume},
    mem::Return,
};
use sark_core::manifold::client::io;

use crate::{
    conn::{
        outputs,
        outputs::{limits, payloads},
    },
    flow,
    frame::{controls, numbers},
    stream,
};

pub(crate) struct Transfer<'a, 'd> {
    outbound: &'a mut outputs::Outbound<'d>,
}

pub(crate) mod raw;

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
        value: NonEmpty<pair::Source<segments::raw::Data<'d, (), core::convert::Infallible>>>,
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
        let cause = match write::Sink::write_slices(&mut prefix, sources) {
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
        body: segments::raw::Data<'d, (), core::convert::Infallible>,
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

    fn restore(self, body: segments::raw::Data<'d, (), core::convert::Infallible>) {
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
    type Item = NonEmpty<pair::Source<segments::raw::Data<'d, (), core::convert::Infallible>>>;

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

    fn commit_to<W: write::Sink>(
        self,
        target: &mut W,
    ) -> Result<(payloads::Write<'d>, Tail<'a>), W::Error> {
        let sources = self.slices();
        let prefix = sources.iter().map(|source| source.len()).sum();
        target.write_slices(sources)?;
        Ok(self.finish(prefix))
    }

    fn finish(self, prefix: usize) -> (payloads::Write<'d>, Tail<'a>) {
        let Self {
            bytes,
            head,
            barrier,
            bound,
        } = self;
        *head = head.after(bytes.len());
        let (payload, retained) = bound.remove();
        let write = match payload {
            None => payloads::Write::Buffered {
                written: prefix,
                accepted: None,
            },
            Some(payloads::Shared::Prefix(data)) => payloads::Write::Buffered {
                written: prefix,
                accepted: Some(data.credit),
            },
            Some(payloads::Shared::Data { data, body }) => payloads::Write::Split {
                prefix_len: prefix,
                credit: data.credit,
                body,
            },
            Some(payloads::Shared::Wire { stream, body, .. }) => payloads::Write::Owned {
                stream,
                prefix_len: prefix,
                body,
            },
        };
        (
            write,
            Tail {
                bytes: bytes.commit(),
                retained,
                barrier,
            },
        )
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

    pub(crate) fn take_write(
        &mut self,
        write: &mut [u8],
    ) -> Result<payloads::Write<'d>, io::Error> {
        let transfer = Transfer::new(&mut *self.outbound);
        let capacity = transfer::Len::prefix(write.len(), transfer::Len::MAX);
        let capacity = demand::Prefix::<{ payloads::MAX_PREFIX }>::FULL.min(capacity);
        let (selected, _) = transfer.select(capacity);
        let mut target = write::raw::Slice::new(write);
        let (write, _) = selected
            .commit_to(&mut target)
            .map_err(io::Error::Capacity)?;
        Ok(write)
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
