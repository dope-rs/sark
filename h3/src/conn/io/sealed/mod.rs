mod buf;
mod front;

pub(crate) use buf::Buf;
pub(crate) use front::{Feedback, Front};

use std::{array, convert::Infallible, mem::MaybeUninit, ops::ControlFlow, ptr, slice};

use dope_quic::{
    conn::stream::resident,
    stream::{
        Charge, release,
        send::{self, admit},
    },
};
use o3::{
    base::cell::region,
    buffer::{
        hold,
        storage::{self, inline},
        write::consume,
    },
    depot::queue::{group, ring},
    mem::{Rejected, slot},
};
use sark_core::manifold::stream::Boundary;
use sark_http::{
    field::metadata::{block, section::rules},
    payload::response::{dispatch::chunk::Chunk, encoded},
};

use crate::{
    conn::{
        self, Refusal,
        io::{
            Batch, Prepared,
            replies::{Frame, Pending, Reply},
            write::{Entry, Queues, Stage, budget::WriteClass, plan::Plan},
        },
        output,
    },
    frame,
    qpack::{encoder, ledger},
    stream,
};

pub(crate) enum Admission<'s, 'd, I, C> {
    Held(slot::Occupied<'s, Pending<'d, I>>),
    Written(slot::Occupied<'s, I>, C),
    Cancelled,
}

pub(crate) fn progressed(
    outcome: admit::Outcome<send::raw::Retained, resident::Error>,
) -> Result<bool, resident::Error> {
    match outcome {
        admit::Outcome::Published | admit::Outcome::Discarded(_) => Ok(true),
        admit::Outcome::Blocked { .. } => Ok(false),
        admit::Outcome::Failed { error, .. } => Err(error),
    }
}

type Section<'a> = (&'a mut encoder::State, &'a ledger::Deferred);
type Runs<T, const K: usize, const R: usize> = (Batch<T, K>, [[T; R]; K]);
type Append<P, T, const K: usize, const R: usize, C> =
    Result<P, Rejected<Runs<T, K, R>, Result<Refusal, C>>>;

pub(in crate::conn::io) trait Deferral<'a, const K: usize> {
    type Cancelled;

    fn live<L>(
        self,
        owners: &[(L, u64); K],
    ) -> Result<Option<ledger::Occupied<'a>>, Self::Cancelled>;
}

impl<'a, const K: usize> Deferral<'a, K> for () {
    type Cancelled = Infallible;

    fn live<L>(self, _: &[(L, u64); K]) -> Result<Option<ledger::Occupied<'a>>, Infallible> {
        Ok(None)
    }
}

impl<'a> Deferral<'a, 1> for Option<Section<'a>> {
    type Cancelled = ();

    fn live<L>(self, [(_, stream)]: &[(L, u64); 1]) -> Result<Option<ledger::Occupied<'a>>, ()> {
        match self {
            Some((encoder, section)) => encoder.deferred(section, *stream).map(Some).ok_or(()),
            None => Ok(None),
        }
    }
}

pub(in crate::conn::io) fn append<
    'a,
    'd,
    M: release::Mode,
    T: Stage<'d>,
    S: Deferral<'a, K>,
    const K: usize,
    const R: usize,
    const CRITICAL_FIRST: bool,
>(
    queues: &mut Queues<'d>,
    entries: Runs<T, K, R>,
    regular: Result<output::WriteCharge, output::Overflow>,
    critical: output::WriteCharge,
    section: S,
) -> Append<M::Projection, T, K, R, S::Cancelled> {
    let lane = WriteClass::Regular.lane();
    let added = const { (K - CRITICAL_FIRST as usize) * (R + 1) };
    let count = if added != 0 {
        let queued = queues.writes.lane_len(lane);
        let limit = queues.regular_write_limit;
        let total = queued.checked_add(added);
        if total.is_none_or(|count| count > limit) {
            let error = conn::Error::QueueRegular {
                queued,
                additional: added,
                limit,
            };
            Err(Refusal::capacity(error, total.is_some() && added <= limit))
        } else {
            Ok(())
        }
    } else {
        Ok(())
    };
    let budget = &mut queues.write_budget;
    let balances = count.and_then(|()| {
        if !T::MAY_CHARGE {
            return Ok(None);
        }
        let charge = regular.map_err(|error| Refusal::Fatal(error.regular()))?;
        let retained =
            WriteClass::Critical.admit(budget.retained, charge, critical, budget.limit)?;
        let next = WriteClass::Regular.admit(
            budget.regular,
            charge,
            output::WriteCharge::default(),
            budget.regular_limit,
        )?;
        Ok(Some((retained, next)))
    });
    let balances = match balances {
        Ok(balances) => balances,
        Err(error) => {
            let error = if T::MAY_CHARGE
                && T::REJECT_OVERSIZED
                && matches!(error, Refusal::Pressure(_))
                && let Ok(charge) = regular
                && let Err(cause) = budget.check(charge, WriteClass::Regular)
            {
                Refusal::Fatal(cause)
            } else {
                error
            };
            return Err(Rejected::new(entries, Ok(error)));
        }
    };
    let batch = match group::Batch::<_, _, K, R>::new(&mut queues.writes) {
        Ok(batch) => batch,
        Err(error) => {
            let cause = Refusal::Pressure(conn::Error::Egress(error));
            return Err(Rejected::new(entries, Ok(cause)));
        }
    };
    let owners: [_; K] = array::from_fn(|index| {
        let lane = if CRITICAL_FIRST && index == 0 {
            WriteClass::Critical.lane()
        } else {
            lane
        };
        (lane, entries.0[index].0.stream_id().get())
    });
    let mut storage = MaybeUninit::uninit();
    let slots = match batch.bind_in(slot::Vacant::new(&mut storage), owners) {
        Ok(slots) => slots,
        Err(error) => {
            let cause = Refusal::Fatal(conn::Error::Egress(error));
            return Err(Rejected::new(entries, Ok(cause)));
        }
    };
    let live = match section.live(&owners) {
        Ok(live) => live,
        Err(cause) => return Err(Rejected::new(entries, Err(cause))),
    };
    if let Some((retained, regular)) = balances {
        budget.retained = retained;
        budget.regular = regular;
    }
    let mut retained = hold::Charge::default();
    let mut observe = M::ENABLED && !CRITICAL_FIRST;
    let (heads, tails) = entries;
    region::Seed::scope(&mut retained, |seed, retained| {
        let mut fill = MaybeUninit::uninit();
        let out = slot::Vacant::new(&mut fill);
        let mut runs = group::Fill::new_in(slots, out, seed.token(), heads, tails);
        let full = loop {
            let ((target, mut value), mut seat) = match runs.next() {
                ControlFlow::Continue(run) => run,
                ControlFlow::Break(full) => break full,
            };
            let identity = target.identity();
            runs = loop {
                let write = value.into_write(identity);
                if observe {
                    let charge = write.content.retained();
                    retained.logical_bytes += charge.logical_bytes;
                    retained.resident_bytes += charge.resident_bytes;
                    retained.owners += charge.owners;
                }
                let (place, lent) = seat.vacant();
                (value, seat) = match lent.insert(place.insert(write)).next() {
                    ControlFlow::Continue(cell) => cell,
                    ControlFlow::Break(runs) => break runs,
                };
            };
            observe = M::ENABLED;
        };
        full.publish();
    });
    if let Some(live) = live {
        live.publish();
    }
    Ok(retained.into())
}

pub(crate) fn defer<'s, 'd, I>(
    prepared: slot::Occupied<'_, Prepared<'_, 'd>>,
    output: slot::Vacant<'s, Pending<'d, I>>,
    initial: I,
    body: Option<impl Frame<'d>>,
    boundary: Boundary,
) -> Result<slot::Occupied<'s, Pending<'d, I>>, conn::Error> {
    let body = match body.map(Frame::admit).transpose() {
        Ok(body) => body,
        Err((error, _)) => {
            prepared.into_inner().discard();
            return Err(conn::Error::Reply(error));
        }
    };
    let (prepared, charge, _) = stage::<false>(prepared, body.as_ref().map(|body| body.0))?;
    defer_staged(
        prepared,
        charge,
        output,
        initial,
        body.map(|stage| stage.1),
        [boundary; 2],
    )
}

#[must_use = "defer the staged response"]
pub(crate) struct Resident<'p, 'a, 'd> {
    prepared: slot::Occupied<'p, Prepared<'a, 'd>>,
    charge: output::WriteCharge,
    body: Option<Plan<Chunk<'d>>>,
}

pub(crate) fn resident<'p, 'a, 'd>(
    prepared: slot::Occupied<'p, Prepared<'a, 'd>>,
    plan: Plan<Chunk<'d>>,
    limit: &send::Limit,
) -> Result<(Resident<'p, 'a, 'd>, Option<Chunk<'d>>), conn::Error> {
    let charge = plan.charge();
    let fits = limit.fits(Charge {
        wire_bytes: charge.wire_bytes,
        resident_bytes: charge.resident_bytes,
        segments: 2,
    });
    let (prepared, charge, trailing) = stage::<true>(prepared, fits.then_some(charge))?;
    let (body, source) = if trailing {
        (Some(plan), None)
    } else {
        (None, Some(plan.into_payload()))
    };
    Ok((
        Resident {
            prepared,
            charge,
            body,
        },
        source,
    ))
}

impl<'d> Resident<'_, '_, 'd> {
    pub(crate) fn defer<'s, I>(
        self,
        output: slot::Vacant<'s, Pending<'d, I>>,
        initial: I,
    ) -> Result<slot::Occupied<'s, Pending<'d, I>>, conn::Error> {
        defer_staged(
            self.prepared,
            self.charge,
            output,
            initial,
            self.body.map(Plan::into_content),
            [Boundary::More, Boundary::End],
        )
    }
}

fn stage<'p, 'a, 'd, const FALLBACK: bool>(
    prepared: slot::Occupied<'p, Prepared<'a, 'd>>,
    body: Option<output::WriteCharge>,
) -> Result<
    (
        slot::Occupied<'p, Prepared<'a, 'd>>,
        output::WriteCharge,
        bool,
    ),
    conn::Error,
> {
    match prepared.stage::<FALLBACK>(body) {
        Ok((charge, trailing)) => Ok((prepared, charge, trailing)),
        Err(error) => {
            prepared.into_inner().discard();
            Err(error)
        }
    }
}

fn defer_staged<'s, 'd, I>(
    mut prepared: slot::Occupied<'_, Prepared<'_, 'd>>,
    charge: output::WriteCharge,
    mut output: slot::Vacant<'s, Pending<'d, I>>,
    initial: I,
    body: Option<impl Into<output::Content<'d>>>,
    [head_end, body_end]: [Boundary; 2],
) -> Result<slot::Occupied<'s, Pending<'d, I>>, conn::Error> {
    if let Err(error) = prepared.get_mut().stage_qpack() {
        prepared.into_inner().discard();
        return Err(error);
    }
    let mut storage = prepared.into_uninit();
    let fields = unsafe { &raw mut (*storage.get_mut().as_mut_ptr()).fields };
    let place = output.get_mut().as_mut_ptr();
    // SAFETY: only the initialized content and journal own resources in the
    // consumed slot. The output fields are disjoint and written once.
    Ok(unsafe {
        ptr::addr_of_mut!((*place).initial).write(initial);
        let trailing = ptr::addr_of_mut!((*place).trailing);
        let head = match body {
            Some(body) => {
                trailing.write(Some(Entry::new(body.into(), body_end)));
                Boundary::More
            }
            None => {
                trailing.write(None);
                head_end
            }
        };
        let content = ptr::addr_of!((*fields).content).read();
        ptr::addr_of_mut!((*place).fields).write(Entry::new(content, head));
        ptr::addr_of_mut!((*place).charge).write(charge);
        let section = ptr::addr_of!((*fields).qpack).read().apply::<false>().1;
        ptr::addr_of_mut!((*place).section).write(section);
        slot::raw::Init::assume_init(output)
    })
}

pub(crate) fn data<const EXACT: bool, P: encoded::raw::Prepared>(
    body: P,
    frame: &mut inline::Bytes,
) -> Result<ControlFlow<usize, P>, storage::BuildError<consume::Error>> {
    use o3::buffer::raw::Target as _;

    if !const { EXACT && matches!(P::EXACT_MAX, Some(max) if max.get() <= inline::CAPACITY - 2) } {
        return Ok(ControlFlow::Continue(body));
    }
    const { assert!(inline::CAPACITY < 64) }
    let width = body.limit();
    let wire = width + 2;
    let bytes = frame.backing_mut();
    bytes[..2].copy_from_slice(&[0, width as u8]);
    // SAFETY: the preparation owns the exact extent, and its maximum plus
    // the DATA header fits the backing. Only the digit region is passed in.
    unsafe {
        let digits = slice::from_raw_parts_mut(bytes.as_mut_ptr().add(2).cast(), width);
        body.write_exact(digits)?;
        frame.set_len(wire);
    }
    Ok(ControlFlow::Break(width))
}

pub(crate) fn send<'s, 'd, M: release::Mode, I>(
    mut owner: slot::Occupied<'s, Pending<'d, I>>,
    conn: &mut conn::Connection<'d, impl rules::Policy, impl rules::Push, impl block::Initial>,
    target: stream::Target,
) -> Result<Admission<'s, 'd, I, M::Projection>, conn::Error> {
    if let Some(section) = &mut owner.get_mut().section
        && let Some(required) = section.required
    {
        if required.get() > conn.qpack.published() {
            return Ok(Admission::Held(owner));
        }
        section.required = None;
    }
    let charge = owner.charge;
    let mut backing = owner.into_uninit();
    let place = backing.get_mut().as_mut_ptr();
    // SAFETY: this occupied value owns the disjoint fields, which retain their
    // initialization until admission consumes them.
    let (fields, trailing, section) = unsafe {
        (
            slot::raw::Adopt::occupied(ptr::addr_of_mut!((*place).fields)),
            (&mut *ptr::addr_of_mut!((*place).trailing))
                .as_mut()
                .map(|entry| slot::raw::Adopt::occupied(ptr::from_mut(entry))),
            &*ptr::addr_of!((*place).section),
        )
    };
    let queues = &mut conn.queues;
    let section = section
        .as_ref()
        .map(|token| (&mut conn.qpack.qpack_encoder, token));
    let attempt = match trailing {
        None => pending::<M, 0>(queues, target, fields, [], charge, section),
        Some(trailing) => pending::<M, 1>(queues, target, fields, [trailing], charge, section),
    };
    match attempt {
        Ok(Some(retained)) => {
            // SAFETY: admission consumed both frame owners. The section token
            // needs no drop, and only the original initial metadata remains.
            let initial =
                unsafe { slot::raw::Adopt::occupied(ptr::addr_of_mut!((*place).initial)) };
            Ok(Admission::Written(initial, retained))
        }
        Ok(None) => {
            drop(unsafe { slot::raw::Init::assume_init(backing) });
            Ok(Admission::Cancelled)
        }
        Err(Refusal::Pressure(_)) => Ok(Admission::Held(unsafe {
            slot::raw::Init::assume_init(backing)
        })),
        Err(Refusal::Fatal(error)) => {
            Pending::discard(
                unsafe { slot::raw::Init::assume_init(backing) },
                Reply::new(conn),
                (target, None),
            );
            Err(error)
        }
    }
}

fn pending<'d, M: release::Mode, const R: usize>(
    queues: &mut Queues<'d>,
    target: stream::Target,
    head: slot::Occupied<'_, Entry<'d>>,
    tail: [slot::Occupied<'_, Entry<'d>>; R],
    charge: output::WriteCharge,
    section: Option<Section<'_>>,
) -> Result<Option<M::Projection>, Refusal> {
    match append::<M, _, _, 1, R, false>(
        queues,
        ([(target, head)], [tail]),
        Ok(charge),
        Default::default(),
        section,
    ) {
        Ok(retained) => Ok(Some(retained)),
        Err(rejected) => {
            let (([(_, head)], [tail]), error) = rejected.into_parts();
            head.into_uninit();
            for entry in tail {
                entry.into_uninit();
            }
            match error {
                Ok(refusal) => Err(refusal),
                Err(()) => Ok(None),
            }
        }
    }
}

pub(in crate::conn::io) fn enqueue(
    prepared: &mut Prepared<'_, '_>,
    prefix: frame::Prefix,
) -> Result<(), conn::Error> {
    let queue = match &mut *prepared.pending {
        Some(queue) => queue,
        empty @ None => empty.insert(
            ring::Fifo::try_new(prepared.capacity)
                .map_err(|error| conn::Error::Encode(encoder::Error::Allocation(error)))?,
        ),
    };
    // SAFETY: this encoder admitted one more nonempty batch while each queued
    // insertion remains pinned; the FIFO has this table's maximum / 32 extent.
    unsafe { ring::raw::Vacant::new(queue) }.push_back((prefix, prepared.fields.qpack.base()));
    Ok(())
}
