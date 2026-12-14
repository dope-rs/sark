use crate::conn::machine::streams::encode::write_body;
use crate::{
    block::Plan,
    conn::{event, machine::streams},
    frame::numbers,
    server::{Connection, Selected, app, task::run},
};
use o3::{
    base::{Either, cell::region::Seed},
    buffer::{
        hold, resident, segments,
        storage::{NonEmpty, Shared, inline::Prefix},
        write,
    },
    depot::array::Len,
    mem::slot::{self, Fork, Leaf, Left, Right},
};
use sark_core::{
    body::credit,
    http::{
        field::{date, metadata::section::rules},
        owner::{
            self, cause,
            evidence::{self, Sink as _},
        },
        payload::response::{dispatch::chunk, encoded::Prepared, status::Code},
    },
    life::{self, exchange, owners, response::Sink, session::report::Report},
    manifold::{
        deadline::control::Transitions, schedule::ControlTurn, stream::Boundary,
        task::response::State,
    },
};
use std::{convert::Infallible, mem::MaybeUninit, time::Instant};

pub mod active;
pub mod encode;
pub mod guard;
pub mod opening;
pub mod status;

pub enum Count {
    Pending,
    Settled,
}

#[repr(C)]
pub struct Head<'d> {
    pub(in crate::server) pending: Pending<'d>,
    pub(in crate::server) state: State,
    pub(in crate::server) linked: hold::Charge,
    pub(in crate::server) copied: bool,
    pub(in crate::server) count: Count,
}

impl<'d> Head<'d> {
    pub fn reject<I, E, C: Copy, M, P, const N: usize, const TASK: bool>(
        row: Selected<'_, I, N>,
        code: Code,
        clock: (&date::Sampled, Instant),
        carrier: streams::Egress<'_, 'd, Plan>,
        owner: C,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        I: run::Incoming<'d>,
        E: event::Evidence,
        M: life::Mode<C, crate::Key, Observer: Transitions<crate::Key>>,
        P: run::Diagnostics<C, M, E, TASK>,
    {
        let Some(idle) = streams::Idle::acquire(carrier) else {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        };
        status::admitted::<I, E, _, _, _, N, TASK>(row, code, clock, idle, owner, mode, report)
    }

    pub(in crate::server) fn new(state: State, count: Count) -> Self {
        Self {
            pending: Pending::default(),
            state,
            linked: hold::Charge::default(),
            copied: false,
            count,
        }
    }

    pub(in crate::server) fn observe<const FINAL: bool, C: Copy, M>(
        &self,
        mode: &mut M,
        exchange: exchange::Id<C, crate::Key>,
    ) where
        M: life::Mode<C, crate::Key, Observer: Transitions<crate::Key>>,
    {
        if self.copied {
            Sink::new(mode, exchange).copied(evidence::Copy::borrowed(self.pending.len()));
        }
        if M::ENABLED || <M::Observer as Transitions<crate::Key>>::ENABLED {
            let charge = if M::ENABLED {
                self.pending.retention()
            } else {
                hold::Charge::default()
            };
            if FINAL {
                mode.ending(exchange, charge, self.linked);
            } else {
                mode.observe(life::Event::ResponseCommitted {
                    exchange,
                    body_bytes: charge.logical,
                    charge,
                    linked: self.linked,
                });
            }
        }
    }
}

pub(crate) const CAPACITY: usize =
    size_of::<Shared<resident::State<'_>>>() - size_of::<usize>() - 2 * size_of::<u8>();

type Inline = Prefix<CAPACITY, 1>;
type Body<'d> = segments::raw::Data<'d, (), Infallible>;
type Shape<'d> = Fork<Leaf<Inline>, Fork<Leaf<Body<'d>>, Leaf<Body<'d>>>>;
type Value<'a, 'd, S> =
    Either<slot::Arm<'a, Leaf<Inline>, u8, S>, slot::Arm<'a, Leaf<Body<'d>>, u8, S>>;

#[doc(hidden)]
#[derive(Default)]
#[repr(transparent)]
pub struct Pending<'d>(slot::Sum<Shape<'d>>);

const _: () = {
    assert!(CAPACITY > 0 && CAPACITY <= u8::MAX as usize);
    assert!(size_of::<Inline>() + size_of::<usize>() == size_of::<Shared<resident::State<'_>>>());
    assert!(size_of::<Pending<'_>>() == size_of::<Body<'_>>() + size_of::<usize>());
    assert!(align_of::<Pending<'_>>() == align_of::<usize>());
};

fn split<'a, 'd, S>(arm: slot::Arm<'a, Shape<'d>, u8, S>) -> Value<'a, 'd, S> {
    match arm.split() {
        Either::Left(inline) => Either::Left(inline),
        Either::Right(data) => match data.split() {
            Either::Left(body) | Either::Right(body) => Either::Right(body),
        },
    }
}

impl<'d> From<Body<'d>> for Pending<'d> {
    fn from(body: Body<'d>) -> Self {
        Self(slot::Sum::new::<Right<Left<()>>>(body))
    }
}

impl<'d> Pending<'d> {
    pub(in crate::server) fn single(body: NonEmpty<Shared<resident::State<'d>>>) -> Self {
        Self::from(Body::from(body))
    }

    pub(in crate::server) fn chunk(source: chunk::Chunk<'d>, boundary: Boundary) -> Self {
        let data = segments::raw::Data::from(source.into_owner());
        match boundary {
            Boundary::End => Self(slot::Sum::new::<Right<Right<()>>>(data)),
            Boundary::More => Self::from(data),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.0.tag() == 0
    }

    pub(in crate::server) fn is_last(&self) -> bool {
        usize::from(self.0.tag()) == <Right<Right<()>> as slot::Path<Shape<'d>>>::INDEX
    }

    pub(crate) fn select(&mut self) -> Option<Value<'_, 'd, &mut slot::Sum<Shape<'d>>>> {
        self.0.edit().ok().map(split)
    }

    pub fn len(&self) -> usize {
        match self.0.read().map(split) {
            Some(Either::Right(body)) => body.get().len().get(),
            Some(Either::Left(body)) => body.get().as_ref().len(),
            None => 0,
        }
    }

    pub fn clear(&mut self) -> usize {
        match self.select() {
            Some(Either::Right(body)) => body.withdraw().len().get(),
            Some(Either::Left(body)) => body.withdraw().as_ref().len(),
            None => 0,
        }
    }

    pub(in crate::server) fn retention(&self) -> hold::Charge {
        match self.0.read().map(split) {
            Some(Either::Right(body)) => *body.get().write_charge(&mut MaybeUninit::uninit()),
            Some(Either::Left(body)) => hold::Charge::from_commit(body.get().as_ref().len(), 0, 0),
            None => hold::Charge::default(),
        }
    }

    pub fn try_inline(&mut self, limit: usize) -> Option<InlineSlot<'_, 'd>> {
        self.inline(Len::try_from(limit).ok()?)
    }

    fn inline(&mut self, limit: Len<CAPACITY>) -> Option<InlineSlot<'_, 'd>> {
        Some(InlineSlot {
            limit,
            empty: self.0.edit().err()?,
        })
    }

    pub(crate) fn spill(&mut self, limit: Len<CAPACITY>) -> InlineSlot<'_, 'd> {
        let Some(slot) = self.inline(limit) else {
            unreachable!("pending")
        };
        slot
    }

    pub fn settle<C: Copy, M, const LOCAL: bool, const CLOSED: bool>(
        self,
        conn: streams::Egress<'_, 'd, Plan>,
        owner: C,
        key: crate::Key,
        mode: &mut M,
        code: numbers::ErrorCode,
    ) where
        M: life::Mode<C, crate::Key>,
    {
        retire::<_, _, LOCAL, CLOSED>(conn, owner, key, mode, code);
        let charge = if M::ENABLED {
            self.retention()
        } else {
            hold::Charge::default()
        };
        drop(self);
        if M::ENABLED {
            owners::Projection::new(mode).apply(owner::Effect::new(
                exchange::Id::new(owner, key),
                charge,
                owner::Change::StagingReleased(if CLOSED {
                    cause::Staging::Closed
                } else {
                    cause::Staging::Reset
                }),
            ));
        }
    }
}

pub struct InlineSlot<'a, 'd> {
    empty: slot::Empty<'a, Shape<'d>, u8>,
    limit: Len<CAPACITY>,
}

impl InlineSlot<'_, '_> {
    pub fn frame<E>(
        self,
        write: impl FnOnce(write::raw::Spare<'_>) -> Result<(), E>,
    ) -> Result<(), E> {
        self.stage(|bytes, limit| bytes.try_spare(limit, write))
    }

    pub(crate) fn body<const EXACT: bool>(
        self,
        value: impl Prepared,
    ) -> Result<usize, crate::conn::Error> {
        self.stage(|bytes, limit| bytes.try_write(limit, |row| write_body::<EXACT>(value, row)))
    }

    fn stage<T, E>(
        self,
        write: impl FnOnce(&mut Inline, Len<CAPACITY>) -> Result<T, E>,
    ) -> Result<T, E> {
        Seed::scope(&mut (), |seed, _root| {
            let (mut space, reserve) = self.empty.reserve(seed);
            let mut inline = space.place::<Left<()>>(&reserve).insert(Inline::new());
            let result = write(inline.get_mut(), self.limit)?;
            if !inline.as_ref().is_empty() {
                reserve.insert::<Left<()>>(inline);
            }
            Ok(result)
        })
    }
}

pub(in crate::server) fn reported<
    C: Copy,
    M: life::Mode<C, crate::Key>,
    P: Report<C, crate::Key, crate::conn::Error>,
>(
    owner: C,
    key: crate::Key,
    error: crate::conn::Error,
    mode: &mut M,
    report: &mut P,
) -> numbers::ErrorCode {
    let code = error.code();
    app::respond(mode, exchange::Id::new(owner, key), &error, report);
    code
}

pub(in crate::server) fn retire<C: Copy, M, const LOCAL: bool, const CLOSED: bool>(
    mut conn: streams::Egress<'_, '_, Plan>,
    owner: C,
    key: crate::Key,
    mode: &mut M,
    code: numbers::ErrorCode,
) where
    M: life::Mode<C, crate::Key>,
{
    if LOCAL
        && !CLOSED
        && let Some(write) = conn.retire(key, code)
    {
        write.release(mode, owner, cause::Staging::Reset);
    }
}

pub(in crate::server) fn entry<
    'd,
    I,
    C: Copy,
    F,
    M,
    O: credit::Origin,
    const N: usize,
    const LOCAL: bool,
    const CLOSED: bool,
>(
    entry: Selected<'_, I, N>,
    credit: &mut credit::Ledger<'_, O>,
    conn: &mut Connection<'d, F>,
    owner: C,
    key: crate::Key,
    mode: &mut M,
    code: numbers::ErrorCode,
) where
    I: run::Reset<'d, O>,
    F: rules::Policy,
    M: life::Mode<C, crate::Key>,
{
    let reset =
        I::reset::<_, _, _, _, LOCAL, CLOSED>(entry.remove(), credit, conn, owner, key, mode, code);
    if let Err(error) = reset {
        if CLOSED {
            M::diagnostic(mode, &error);
            return;
        }
        let code = numbers::ErrorCode::CODES.credit(&error);
        if LOCAL {
            retire::<_, _, true, false>(conn.egress(), owner, key, mode, code);
        } else {
            conn.egress().cancel(key, code);
        }
    }
}
