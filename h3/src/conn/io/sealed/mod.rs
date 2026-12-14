mod buf;
mod front;

pub(crate) use buf::Buf;
pub(crate) use front::{Feedback, Front};

use std::{array, convert::Infallible, mem::MaybeUninit, ops::ControlFlow};

use dope_quic::{
    conn::stream::resident,
    stream::{
        release,
        send::{self, admit},
    },
};
use o3::{
    base::cell::region,
    buffer::hold,
    depot::{heap::packed, queue::group},
    mem::{Rejected, slot},
};
use sark_core::http::field::metadata::{block, section::rules};
use sark_core::route::fault::Full;

use crate::{
    conn::{
        self, Refusal,
        io::{
            Heads,
            replies::{Pending, Reply},
            write::{Queues, Stage, budget::WriteClass},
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
    heads: Heads<T, K>,
    tails: [[T; R]; K],
    regular: Result<output::WriteCharge, output::Overflow>,
    critical: output::WriteCharge,
    section: S,
) -> Append<M::Projection, T, K, R, S::Cancelled> {
    let entries = (heads, tails);
    let lane = WriteClass::Regular.lane();
    let added = const {
        assert!(K > 0 && (!CRITICAL || R == 0));
        K * (R + 1) - CRITICAL as usize
    };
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
                let (place, lent) = seat.vacant();
                let write = place.insert(value.into_write(identity));
                if !critical && let [total] = retained {
                    let charge = write.content.retained();
                    total.logical += charge.logical;
                    total.resident += charge.resident;
                    total.owners += charge.owners;
                }
                (value, seat) = match lent.insert(write).next() {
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
    let heads = [(target, &mut owner.fields)];
    let charge = Ok(owner.charge);
    let zero = output::WriteCharge::default();
    let queues = &mut conn.queues;
    let attempt = match &mut owner.trailing {
        None => append::<M, _, _, 1, 0, false>(queues, heads, [[]], charge, zero, section)
            .map_err(Rejected::discard),
        Some(trailing) => {
            append::<M, _, _, 1, 1, false>(queues, heads, [[trailing]], charge, zero, section)
                .map_err(Rejected::discard)
        }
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
