use core::marker;

use frame::{layout, numbers};
use modes::Mode;
use o3::buffer::{resident, segments};
use sark_core::{life::{self, owners, session}, manifold::stream::Boundary};
use sark_http::{field::metadata::section::rules, owner::{self, cause, evidence}};

use crate::{
    conn,
    conn::{
        event, machine,
        machine::{ops::state, streams, streams::retained},
        outputs,
        outputs::{modes, payloads},
    },
    flow, frame, stream,
};

mod raw;

/// One source, its bounded flow debit, and the output it was admitted against.
pub(super) struct Prepared<'a, 'd, M: Mode, S> {
    stream_id: stream::Id,
    boundary: Boundary,
    output: &'a mut outputs::Outbound<'d>,
    commit: Commit<'a, M>,
    source: S,
}

struct Commit<'a, M: Mode> {
    next_state: stream::State,
    state: &'a mut stream::State,
    debit: flow::Debit<'a>,
    marker: marker::PhantomData<fn() -> M>,
}

struct Bound<'a, 'd, S> {
    slot: payloads::Entry<'a, 'd>,
    mark: payloads::Mark,
    header: [u8; frame::HEADER_LEN],
    commit: Commit<'a, modes::Retained>,
    source: S,
}

pub(super) struct Sent {
    pub(super) length: numbers::Length,
    pub(super) state: stream::State,
}

pub(super) trait Source {
    type Prefix<const N: usize>;

    fn len<M: Mode>(&self) -> usize;

    fn prefix<const N: usize>(self, amount: usize) -> Result<Self::Prefix<N>, conn::Error>;

    fn resident<const N: usize>(_: &Self::Prefix<N>, _: usize) -> usize {
        0
    }
}

pub(super) enum Outcome<'a, 'd, M: Mode, S> {
    Ready(Prepared<'a, 'd, M, S>),
    Blocked(conn::DataBlock),
    Failed(conn::Error),
}

impl Source for layout::Parts<'_> {
    type Prefix<const N: usize> = Self;

    fn len<M: Mode>(&self) -> usize {
        self.first.len() + self.second.len()
    }

    fn prefix<const N: usize>(self, _: usize) -> Result<Self, conn::Error> { Ok(self) }
}

impl<'a, 'd> Source for &'a mut segments::Source<'d> {
    type Prefix<const N: usize> = segments::source::Prefix<'a, 'd, N>;

    fn len<M: Mode>(&self) -> usize {
        if M::RETAINED {
            segments::Source::len(self)
        } else {
            self.front().map_or(0, <[u8]>::len)
        }
    }

    fn prefix<const N: usize>(self, amount: usize) -> Result<Self::Prefix<N>, conn::Error> {
        segments::Source::prefix::<N>(self, amount).map_err(conn::Error::Consume)
    }

    fn resident<const N: usize>(prefix: &Self::Prefix<N>, _: usize) -> usize {
        prefix.resident()
    }
}

impl Commit<'_, modes::Buffered> {
    fn commit(self) -> Sent {
        let length = self.debit.length();
        self.debit.commit();
        *self.state = self.next_state;
        Sent {
            length,
            state: self.next_state,
        }
    }
}

impl Commit<'_, modes::Retained> {
    fn commit(self) -> (Sent, flow::Reserved) {
        let length = self.debit.length();
        let credit = self.debit.reserve();
        *self.state = self.next_state;
        (
            Sent {
                length,
                state: self.next_state,
            },
            credit,
        )
    }
}

impl<'a, 'd, M: Mode, S: Source> Prepared<'a, 'd, M, S> {
    /// Admits flow and resident charge while retaining the source and output borrow.
    pub(super) fn prepare<const N: usize, R, F, C, A, E>(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
        key: stream::Key,
        source: S,
        boundary: Boundary,
        max: streams::Limit,
    ) -> Outcome<'a, 'd, M, S::Prefix<N>>
    where
        R: crate::Role,
        C: session::Storage + o3::buffer::raw::Convert<resident::Shared<'d>>,
        F: rules::Policy,
        A: rules::Push,
        E: event::Evidence,
    {
        let len = source.len::<M>();
        let machine::Connection {
            egress,
            state:
                state::State {
                    settings: config,
                    flow,
                    active_streams: active,
                    ..
                },
            ..
        } = conn;
        let frame = config.peer.max_frame_size;
        let record = match active.store.active_mut(key) {
            Some(record) => record,
            None => return Outcome::Failed(conn::Error::InactiveStream(key)),
        };
        let send = &mut record.send_window;
        let room = match egress
            .outbound
            .room::<M>()
            .and_then(|room| room.checked_sub(frame::HEADER_LEN))
        {
            Some(room) => room,
            None => return Outcome::Blocked(conn::DataBlock::Egress),
        };
        if len != 0 && room == 0 {
            return Outcome::Blocked(conn::DataBlock::Egress);
        }
        if len != 0 && flow.send_window.available() == 0 {
            return Outcome::Blocked(conn::DataBlock::ConnectionFlow);
        }
        if len != 0 && send.available() == 0 {
            return Outcome::Blocked(conn::DataBlock::StreamFlow);
        }
        let debit = flow::Pair {
            conn: &mut flow.send_window,
            stream: send,
        }
        .debit_up_to(key, frame.take(len.min(room).min(max.get())));
        let sent = debit.length().into_usize();
        let boundary = if sent == len {
            boundary
        } else {
            Boundary::More
        };
        let state = &mut record.state;
        let next = match state.send(stream::Event::Data { boundary }) {
            Ok(next) => next,
            Err(error) => return Outcome::Failed(conn::Error::Transition(key.id(), error)),
        };
        let source = match source.prefix::<N>(sent) {
            Ok(source) => source,
            Err(error) => return Outcome::Failed(error),
        };
        if M::RETAINED
            && let Err(error) = egress.outbound.payloads.check_charge(S::resident::<N>(&source, sent))
        {
            return Outcome::Failed(conn::Error::RetainedCharge(error));
        }
        Outcome::Ready(Prepared {
            stream_id: key.id(),
            boundary,
            output: &mut egress.outbound,
            commit: Commit {
                next_state: next,
                state,
                debit,
                marker: marker::PhantomData,
            },
            source,
        })
    }
}

impl Prepared<'_, '_, modes::Buffered, layout::Parts<'_>> {
    pub(super) fn send(self) -> Result<Sent, conn::Error> {
        // SAFETY: prepare admits the minimum of this exact source's byte sum,
        // frame size, output room, requested limit, and both flow windows. The
        // private Prepared retains these immutable slices and that same length
        // until commit, so both ranges remain within their original sources.
        let (first, second) =
            unsafe { raw::parts(self.source, self.commit.debit.length().into_usize()) };
        let Self {
            stream_id: id,
            boundary,
            output,
            commit,
            source: _,
        } = self;
        let header = layout::Data::wire_header(id, boundary, commit.debit.length());
        output.try_append([&header, first, second])?.commit();
        Ok(commit.commit())
    }
}

impl<'a, 'd, S> Prepared<'a, 'd, modes::Retained, S> {
    fn bind(self) -> Result<Bound<'a, 'd, S>, conn::Error> {
        let Self {
            stream_id: id,
            boundary,
            output,
            commit,
            source,
        } = self;
        let mark = output.head.after(output.bytes.len());
        let slot = match output.payloads.try_reserve(u64::from(id.into_u32())) {
            Ok(slot) => slot,
            Err(error) => return Err(conn::Error::Egress(error)),
        };
        Ok(Bound {
            slot,
            mark,
            header: layout::Data::wire_header(id, boundary, commit.debit.length()),
            commit,
            source,
        })
    }
}

impl Prepared<'_, '_, modes::Retained, retained::Parts<'_>>
{
    pub(super) fn send(self) -> Result<Sent, conn::Error> {
        let Bound {
            slot,
            mark,
            header,
            commit,
            source,
        } = self.bind()?;
        let (inline, body) = source
            .try_take(commit.debit.length().into_usize())
            .map_err(conn::Error::Retain)?;
        let (sent, credit) = commit.commit();
        let payload = payloads::Shared::data(mark, header, inline, body, credit);
        slot.insert(payload);
        Ok(sent)
    }
}

impl<'d, R, F, C, A, E> streams::Set<'_, 'd, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + o3::buffer::raw::Convert<resident::Shared<'d>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub(crate) fn try_source<const STAGED: bool, K: Copy, M: life::Mode<K, stream::Key>>(
        &mut self,
        key: stream::Key,
        data: &mut segments::Source<'d>,
        boundary: Boundary,
        max: streams::Limit,
        owner: &mut owners::Sink<'_, K, M>,
    ) -> Result<conn::DataOutcome, conn::Error> {
        if M::ENABLED {
            self.send_source::<STAGED, 1, _, _>(key, data, boundary, max, owner)
        } else {
            self.send_source::<STAGED, 0, _, _>(key, data, boundary, max, owner)
        }
    }

    fn send_source<const STAGED: bool, const N: usize, K: Copy, M: life::Mode<K, stream::Key>>(
        &mut self,
        key: stream::Key,
        data: &mut segments::Source<'d>,
        boundary: Boundary,
        max: streams::Limit,
        owner: &mut owners::Sink<'_, K, M>,
    ) -> Result<conn::DataOutcome, conn::Error> {
        if STAGED && segments::Source::len(data) <= payloads::Ledger::MAX_MATERIALIZED_TAIL {
            let boundary = if data.front().is_some_and(|first| first.len() != segments::Source::len(data)) {
                Boundary::More
            } else {
                boundary
            };
            let ready = match Prepared::<modes::Buffered, _>::prepare::<N, _, _, _, _, _>(
                self.conn, key, data, boundary, max,
            ) {
                Outcome::Ready(ready) => ready,
                Outcome::Blocked(block) => return Ok(conn::DataOutcome::Blocked(block)),
                Outcome::Failed(error) => return Err(error),
            };
            let Prepared { stream_id, boundary, output, commit, source } = ready;
            let written = commit.debit.length().into_usize();
            let released = source.released_charges();
            let first = match source.as_ref().front() {
                Some(first) => first,
                None => &[],
            };
            let parts = layout::Parts::new(first, &[]);
            // SAFETY: Buffered admission bounds this same live first span by
            // the frame, output room, requested limit, and both flow windows.
            let (first, second) = unsafe { raw::parts(parts, written) };
            let header = layout::Data::wire_header(stream_id, boundary, commit.debit.length());
            output.try_append([&header, first, second])?.commit();
            let sent = commit.commit();
            if matches!(sent.state, stream::State::Closed) {
                self.conn.state.active_streams.remove_key(key, false);
            }
            source.discard::<false>();
            for released in released {
                if written != 0 {
                    owner.apply(owner::Effect::new(key, released, owner::Change::StagingReleased(cause::Staging::Buffered)));
                    owner.copied(key, evidence::Copy { read: written, written, cause: evidence::Cause::Framed });
                }
            }
            return Ok(conn::DataOutcome::sent(written));
        }
        let ready = match Prepared::<modes::Retained, _>::prepare::<N, _, _, _, _, _>(
            self.conn, key, data, boundary, max,
        ) {
            Outcome::Ready(ready) => ready,
            Outcome::Blocked(block) => return Ok(conn::DataOutcome::Blocked(block)),
            Outcome::Failed(error) => return Err(error),
        };
        let Bound { slot, mark, header, commit, source } = ready.bind()?;
        let acquired = if STAGED { source.split_charges() } else { source.charges() };
        let body = source.try_commit::<false>().map_err(conn::Error::Segments)?;
        let (sent, credit) = commit.commit();
        slot.insert(payloads::Shared::data(mark, header, payloads::Inline::EMPTY, body, credit));
        if matches!(sent.state, stream::State::Closed) {
            self.conn.state.active_streams.remove_key(key, false);
        }
        for acquired in acquired {
            let cause = if STAGED { cause::Acquire::Split } else { cause::Acquire::StreamChunk };
            owner.apply(owner::Effect::new(key, acquired, owner::Change::StagingAcquired(cause)));
        }
        Ok(conn::DataOutcome::sent(sent.length.into_usize()))
    }
}

const _: () = assert!(size_of::<Sent>() == 2 * size_of::<u32>());
