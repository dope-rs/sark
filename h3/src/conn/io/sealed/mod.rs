mod buf;
mod front;

pub(crate) use buf::Buf;
pub(crate) use front::{Feedback, Front};

use std::{array, convert::Infallible, mem::MaybeUninit, ops::ControlFlow};

use dope_quic::{
    conn::stream::resident,
    stream::{
        Charge, release,
        send::{self, admit},
    },
};
use o3::{
    base::cell::region,
    buffer::hold,
    depot::{heap::packed, queue::group},
    mem::{Rejected, slot},
};
use sark_core::http::{
    field::metadata::{block, section::rules},
    payload::response::dispatch::chunk::Chunk,
};
use sark_core::{manifold::stream::Boundary, route::fault::Full};

use crate::{
    conn::{
        self, Refusal,
        io::{
            Heads, Prepared,
            replies::{Frame, Pending, Reply},
            write::{Batch, Entry, Queues, Stage, budget::WriteClass, plan::Plan},
        },
        output,
    },
    qpack::{encoder, ledger},
    stream,
};

pub(crate) enum Admission<'s, I, C> {
    Held,
    Written(&'s mut I, C),
    Cancelled,
}

pub(crate) fn progressed(
    outcome: admit::Outcome<send::Retained, resident::Error>,
) -> Result<bool, resident::Error> {
    match outcome {
        admit::Outcome::Published | admit::Outcome::Discarded(_) => Ok(true),
        admit::Outcome::Blocked { .. } => Ok(false),
        admit::Outcome::Failed { error, .. } => Err(error),
    }
}

type Section<'a> = (&'a mut encoder::State, &'a ledger::Deferred);
type Runs<T, const K: usize, const R: usize> = (Heads<T, K>, [[T; R]; K]);
type Append<P, T, const K: usize, const R: usize, C> =
    Result<P, Rejected<Runs<T, K, R>, Result<Refusal, C>>>;

pub(in crate::conn::io) trait Deferral<'a, const K: usize> {
    type Cancelled;

    fn live<L>(
        self,
        owners: &[(L, u64); K],
    ) -> Result<Option<packed::Pending<'a>>, Self::Cancelled>;
}

impl<'a, const K: usize> Deferral<'a, K> for () {
    type Cancelled = Infallible;

    fn live<L>(self, _: &[(L, u64); K]) -> Result<Option<packed::Pending<'a>>, Infallible> {
        Ok(None)
    }
}

impl<'a> Deferral<'a, 1> for Option<Section<'a>> {
    type Cancelled = ();

    fn live<L>(self, [(_, stream)]: &[(L, u64); 1]) -> Result<Option<packed::Pending<'a>>, ()> {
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
    const CRITICAL: bool,
>(
    queues: &mut Queues<'d>,
    batch: Batch<T, K, CRITICAL>,
    tails: [[T; R]; K],
    section: S,
) -> Append<M::Projection, T, K, R, S::Cancelled> {
    let (heads, regular, critical) = batch.into_parts();
    let entries = (heads, tails);
    let lane = WriteClass::Regular.lane();
    let added = const { Batch::<T, K, CRITICAL>::regular_len::<R>() };
    let count = if added != 0 {
        let queued = queues.writes.lane_len(lane);
        let limit = queues.regular_write_limit;
        let total = queued.checked_add(added);
        if total.is_none_or(|count| count > limit) {
            let error = conn::Error::QueueRegular(Full {
                used: queued,
                added,
                limit,
            });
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
        if added == 0 {
            return Ok(Some((retained, charge)));
        }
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
        let lane = if CRITICAL && index == 0 {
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
        if added != 0 {
            budget.regular = regular;
        }
    }
    let mut retained = M::Projection::default();
    let (heads, tails) = entries;
    region::Seed::scope(&mut retained, |seed, retained| {
        let retained: &mut [hold::Charge] = retained.as_mut();
        let mut critical = CRITICAL;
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
                if !critical && let [total] = retained {
                    let charge = write.content.retained();
                    total.logical += charge.logical;
                    total.resident += charge.resident;
                    total.owners += charge.owners;
                }
                let (place, lent) = seat.vacant();
                (value, seat) = match lent.insert(place.insert(write)).next() {
                    ControlFlow::Continue(cell) => cell,
                    ControlFlow::Break(runs) => break runs,
                };
            };
            critical = false;
        };
        full.publish();
    });
    if let Some(live) = live {
        live.publish();
    }
    Ok(retained)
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
    output: slot::Vacant<'s, Pending<'d, I>>,
    initial: I,
    body: Option<impl Into<output::Content<'d>>>,
    [head_end, body_end]: [Boundary; 2],
) -> Result<slot::Occupied<'s, Pending<'d, I>>, conn::Error> {
    if let Err(error) = prepared.get_mut().stage_qpack() {
        prepared.into_inner().discard();
        return Err(error);
    }
    let fields = prepared.into_inner().fields;
    let trailing = body.map(|body| Entry::new(body.into(), body_end));
    let boundary = if trailing.is_some() {
        Boundary::More
    } else {
        head_end
    };
    Ok(output.insert(Pending {
        initial,
        fields: Entry::new(fields.content, boundary),
        trailing,
        charge,
        section: fields.qpack.apply::<false>().1,
    }))
}

pub(crate) fn send<'s, 'd, M: release::Mode, I>(
    owner: &'s mut Pending<'d, I>,
    conn: &mut conn::Connection<'d, impl rules::Policy, impl rules::Push, impl block::Initial>,
    target: stream::Target,
) -> Result<Admission<'s, I, M::Projection>, conn::Error> {
    if let Some(section) = &mut owner.section
        && let Some(required) = section.required
    {
        if required.get() > conn.qpack.published() {
            return Ok(Admission::Held);
        }
        section.required = None;
    }
    let section = owner
        .section
        .as_ref()
        .map(|token| (&mut conn.qpack.qpack_encoder, token));
    let batch = Batch::regular([(target, &mut owner.fields)], Ok(owner.charge));
    let queues = &mut conn.queues;
    let attempt = match &mut owner.trailing {
        None => {
            append::<M, _, _, 1, 0, false>(queues, batch, [[]], section).map_err(Rejected::discard)
        }
        Some(trailing) => append::<M, _, _, 1, 1, false>(queues, batch, [[trailing]], section)
            .map_err(Rejected::discard),
    };
    match attempt {
        Ok(retained) => Ok(Admission::Written(&mut owner.initial, retained)),
        Err(Err(())) => Ok(Admission::Cancelled),
        Err(Ok(Refusal::Pressure(_))) => Ok(Admission::Held),
        Err(Ok(Refusal::Fatal(error))) => {
            owner.discard(Reply::new(conn), (target, None));
            Err(error)
        }
    }
}
