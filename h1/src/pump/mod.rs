use crate::{
    switch::{self, Engine},
    wire::recv::BODY_CAPACITY,
};
use core::convert::Infallible;
use dope::manifold::app::receive::{Failure, Outcome};
use o3::buffer::{
    View,
    bytes::window::Snapshot,
    hold, resident,
    storage::{self, AllocError, alloc::Error::Allocation},
    write::Sink,
};
use o3::mem::slot;
use sark_core::manifold::duplex::{self, machine};
use std::{
    mem::{self, MaybeUninit},
    ops,
};

use sark_core::http::h1::switch::Kind;

mod reject;

pub use reject::Reject;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Operation {
    Prepare,
    Append,
    Switch(Kind),
    Task,
}

impl Operation {
    pub fn write(self, buffer: &mut Snapshot<BODY_CAPACITY>, bytes: &[u8]) -> Result<(), Reject> {
        buffer
            .write_slice(bytes)
            .map_err(|cause| self.reject(cause))
    }

    pub(crate) fn reject(self, error: AllocError) -> Reject {
        match error {
            AllocError::Capacity(cause) => Reject::Capacity {
                operation: self,
                cause,
            },
            AllocError::Alloc(Allocation(cause)) => Reject::Exhausted {
                operation: self,
                cause,
            },
        }
    }
}

pub enum Tail<H = ()> {
    Empty,
    Handoff { staged: H, range: ops::Range<usize> },
}

const _: () = {
    assert!(mem::size_of::<Tail>() == 3 * mem::size_of::<usize>());
    assert!(mem::align_of::<Tail>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Tail<Infallible>>() <= mem::size_of::<Tail<()>>());
};

impl<H> Tail<H> {
    pub fn handoff<'d, D, T, S>(
        self,
        engine: &mut T,
        source: &S,
        budget: &resident::Budget<'d, S::Payer>,
    ) -> Outcome
    where
        D: duplex::Session<'d>,
        T: Engine<'d, Staged = H, Live = machine::Machine<'d, D>>,
        S: hold::raw::Retain<'d>,
    {
        let Self::Handoff { range, .. } = self else {
            return Outcome::Continue;
        };
        let input = match View::new(source).try_get(range) {
            Ok(input) => input,
            Err(error) => return Outcome::Failed(Failure::Hold(hold::Error::Range(error))),
        };
        let raw = match engine.staged_mut() {
            Ok(raw) => raw,
            Err(switch::Mode::Http | switch::Mode::Raw(_)) => return Outcome::CloseAfter,
        };
        let slot = match raw.input() {
            machine::Access::Vacant(slot) => slot,
            machine::Access::Blocked => return Outcome::CloseAfter,
        };
        match suffix(slot, input, *budget) {
            Ok(()) => Outcome::Continue,
            Err(error) => Outcome::Failed(Failure::Hold(error)),
        }
    }
}

fn suffix<'d, D: duplex::Session<'d>, S: hold::raw::Retain<'d>>(
    slot: machine::Input<'_, 'd, D>,
    view: View<'_, S>,
    budget: resident::Budget<'d, S::Payer>,
) -> Result<(), hold::Error> {
    let Ok(view) = storage::NonEmpty::try_new(view) else {
        let mut copy = MaybeUninit::<storage::Owned<resident::Budget<'d>>>::uninit();
        S::try_copy(view, budget, slot::Vacant::new(&mut copy))?;
        return Ok(());
    };
    retain(slot, view, budget)
}

pub(crate) fn retain<'d, D: duplex::Session<'d>, S: hold::raw::Retain<'d>>(
    slot: machine::Input<'_, 'd, D>,
    view: storage::NonEmpty<View<'_, S>>,
    budget: resident::Budget<'d, S::Payer>,
) -> Result<(), hold::Error> {
    slot.commit(budget.try_retain(view)?.into());
    Ok(())
}
