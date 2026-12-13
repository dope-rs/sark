use core::iter;

use o3::{
    buffer::pool,
    mem::{self, slot},
};

use crate::{
    field::metadata::{
        block::{Connect, Initial, Kind},
        lower,
        section::{rules, state::decode::Final, storage},
    },
    payload::compress::dynamic::insert::stages::Ready,
};
use decoder::Core;
use header::Header;
use phase::Phase;

mod decoder;
mod error;
mod header;
mod limit;
pub(in crate::field::metadata) mod mode;
mod phase;
mod strings;

pub use decoder::Decoder;
pub use error::Error;

#[derive(Debug, PartialEq, Eq)]
pub enum Failure<E> {
    Decode(Error),
    Sink(E),
}

impl<E> From<Error> for Failure<E> {
    fn from(cause: Error) -> Self {
        Self::Decode(cause)
    }
}

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Admission {
    Admitted,
    Exceeded,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum HeaderPhase {
    Idle,
    Active,
    Failed,
    Store,
    Discard,
}

pub struct Blocks<P: rules::Policy, C: Initial, M> {
    core: Core,
    scratch: storage::Scratch,
    state: mem::raw::Storage<State<P, C, M>>,
}

enum State<P: rules::Policy, C: Initial, M> {
    Idle(Ready),
    Active(Progress<P, C, M>),
}

struct Progress<P: rules::Policy, C: Initial, M> {
    metadata: M,
    source: Source<P, C>,
    budget: limit::Budget,
}

enum Source<P: rules::Policy, C: Initial> {
    Store(Phase<header::Active<P, C>>, Header<P, C>),
    Discard(Phase<mode::Facts>),
}

struct Access<'a, P: rules::Policy, C: Initial, M> {
    core: &'a mut Core,
    scratch: &'a mut storage::Scratch,
    slot: slot::Vacant<'a, State<P, C, M>, (), slot::Tagged>,
}

pub struct Idle<'a, P: rules::Policy, C: Initial, M> {
    access: Access<'a, P, C, M>,
    table: Ready,
}

pub struct Active<'a, P: rules::Policy, C: Initial, M> {
    access: Access<'a, P, C, M>,
    progress: Progress<P, C, M>,
}

type Taken<'a, P, C, M> = (State<P, C, M>, Access<'a, P, C, M>);
type Verdict<P, C> = (Final<P, C>, Admission);
type Outcome<T> = Result<T, Failure<lower::Error>>;

impl<P: rules::Policy, C: Initial, M> Blocks<P, C, M> {
    pub fn new(decoder: Decoder) -> Self {
        Self {
            core: decoder.core,
            scratch: storage::Scratch::default(),
            state: mem::raw::Storage::filled(State::Idle(decoder.dyn_table), ()),
        }
    }

    pub fn into_decoder(mut self) -> Option<Decoder> {
        let (State::Idle(table), _) = self.take().ok()? else {
            return None;
        };
        Some(Decoder {
            dyn_table: table,
            core: self.core,
        })
    }

    pub fn set_max_size(&mut self, maximum: usize) -> Result<(), HeaderPhase> {
        match self.state.get_mut() {
            Some(State::Idle(table)) => {
                self.core.set_max_size(table, maximum);
                Ok(())
            }
            Some(State::Active(_)) => Err(HeaderPhase::Active),
            None => Err(HeaderPhase::Failed),
        }
    }

    pub fn pending(&self) -> Option<&M> {
        match self.state.get()? {
            State::Idle(_) => None,
            State::Active(progress) => Some(&progress.metadata),
        }
    }

    fn take(&mut self) -> Result<Taken<'_, P, C, M>, HeaderPhase> {
        let (state, slot) = self.state.occupied().ok_or(HeaderPhase::Failed)?.take();
        let access = Access {
            core: &mut self.core,
            scratch: &mut self.scratch,
            slot,
        };
        Ok((state, access))
    }

    pub fn idle(&mut self) -> Result<Idle<'_, P, C, M>, HeaderPhase> {
        let (state, access) = self.take()?;
        match state {
            State::Idle(table) => Ok(Idle { access, table }),
            active => {
                access.slot.insert(active);
                Err(HeaderPhase::Active)
            }
        }
    }

    pub fn active(&mut self) -> Result<Active<'_, P, C, M>, HeaderPhase> {
        let (state, access) = self.take()?;
        match state {
            State::Active(progress) => Ok(Active { access, progress }),
            idle => {
                access.slot.insert(idle);
                Err(HeaderPhase::Idle)
            }
        }
    }
}

impl<P: rules::Policy, C: Initial, M> Access<'_, P, C, M> {
    fn begin(self, metadata: M, source: Source<P, C>) {
        self.slot.insert(State::Active(Progress {
            metadata,
            source,
            budget: limit::Budget::new(self.core.max_header_list_size),
        }));
    }

    fn seal(self, table: Ready, header: Header<P, C>, admit: Admission) -> Outcome<Verdict<P, C>> {
        let head = header.finish(self.scratch)?;
        self.slot.insert(State::Idle(table));
        Ok((head, admit))
    }
}

impl<P: rules::Policy, C: Initial, M> Idle<'_, P, C, M> {
    pub fn restore(self) {
        self.access.slot.insert(State::Idle(self.table));
    }

    fn try_header(
        self,
        lease: pool::Span,
        kind: Kind,
        connect: Connect,
    ) -> Result<(Self, Header<P, C>), lower::Error> {
        let writer = match storage::Writer::try_new(lease) {
            Ok(writer) => writer,
            Err(cause) => {
                self.restore();
                return Err(lower::Error::Capacity { cause });
            }
        };
        self.access.scratch.clear();
        Ok((self, Header::new(writer, kind, connect)))
    }

    pub fn begin(
        self,
        metadata: M,
        lease: pool::Span,
        kind: Kind,
        connect: Connect,
    ) -> Result<(), lower::Error> {
        let (idle, header) = self.try_header(lease, kind, connect)?;
        idle.access.begin(
            metadata,
            Source::Store(Phase::Representation(idle.table), header),
        );
        Ok(())
    }

    pub fn skip(self, metadata: M) {
        self.access
            .begin(metadata, Source::Discard(Phase::Representation(self.table)));
    }

    pub fn decode<'a, A: rules::Push>(
        self,
        lease: pool::Span,
        kind: Kind,
        connect: Connect,
        input: (&'a [u8], Option<impl Iterator<Item = &'a [u8]>>),
    ) -> Outcome<Verdict<P, C>> {
        let (idle, mut header) = self
            .try_header(lease, kind, connect)
            .map_err(Failure::Sink)?;
        let access = idle.access;
        let mut budget = limit::Budget::new(access.core.max_header_list_size);
        let table = complete::<A, _>(
            access.core,
            idle.table,
            input,
            &mut budget,
            &mut header.step(access.scratch),
        )?;
        access.seal(table, header, budget.admission)
    }

    pub fn discard<'a>(
        self,
        input: (&'a [u8], Option<impl Iterator<Item = &'a [u8]>>),
    ) -> Result<(), Error> {
        let maximum = input.1.as_ref().and(self.access.core.max_header_list_size);
        let table = complete::<rules::RejectPush, _>(
            self.access.core,
            self.table,
            input,
            &mut limit::Budget::new(maximum),
            &mut (),
        )?;
        self.access.slot.insert(State::Idle(table));
        Ok(())
    }
}

fn complete<'a, A: rules::Push, S: mode::Kind>(
    core: &mut Core,
    table: Ready,
    (first, rest): (&'a [u8], Option<impl Iterator<Item = &'a [u8]>>),
    budget: &mut limit::Budget,
    sink: &mut S,
) -> Result<Ready, S::Error> {
    match rest {
        None => core.decode_to::<S, A>(table, first, budget, sink),
        Some(rest) => Phase::Representation(table)
            .feed_all::<A, S>(core, budget, iter::once(first).chain(rest), sink)?
            .finish(core, sink)
            .map_err(Into::into),
    }
}

impl<P: rules::Policy, C: Initial, M> Active<'_, P, C, M> {
    pub fn metadata_mut(&mut self) -> &mut M {
        &mut self.progress.metadata
    }

    pub fn restore(self) {
        self.access.slot.insert(State::Active(self.progress));
    }

    pub fn feed_all<'a, A: rules::Push>(
        mut self,
        parts: impl IntoIterator<Item = &'a [u8]>,
    ) -> Outcome<()> {
        let budget = &mut self.progress.budget;
        let core = self.access.core;
        self.progress.source = match self.progress.source {
            Source::Store(phase, mut header) => {
                let phase = phase.feed_all::<A, _>(
                    core,
                    budget,
                    parts,
                    &mut header.step(self.access.scratch),
                )?;
                Source::Store(phase, header)
            }
            Source::Discard(phase) => {
                let phase = phase.feed_all::<rules::RejectPush, _>(core, budget, parts, &mut ())?;
                Source::Discard(phase)
            }
        };
        self.access.slot.insert(State::Active(self.progress));
        Ok(())
    }

    pub fn finish(self) -> Outcome<Option<Verdict<P, C>>> {
        let access = self.access;
        match self.progress.source {
            Source::Store(phase, mut header) => {
                let table = phase.finish(access.core, &mut header.step(access.scratch))?;
                access
                    .seal(table, header, self.progress.budget.admission)
                    .map(Some)
            }
            Source::Discard(phase) => {
                let table = phase.finish(access.core, &mut ())?;
                access.slot.insert(State::Idle(table));
                Ok(None)
            }
        }
    }

    pub fn discard(self) -> Result<HeaderPhase, Error> {
        let access = self.access;
        let (table, source) = match self.progress.source {
            Source::Store(phase, mut header) => {
                let table = phase.finish(access.core, &mut header.step(access.scratch))?;
                access.scratch.clear();
                (table, HeaderPhase::Store)
            }
            Source::Discard(phase) => (phase.finish(access.core, &mut ())?, HeaderPhase::Discard),
        };
        access.slot.insert(State::Idle(table));
        Ok(source)
    }
}
