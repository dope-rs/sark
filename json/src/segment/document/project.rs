use std::{num::NonZero, task::Poll};

use o3::mem::slot;

use crate::segment::{
    self, Admitted, Document, Outcome,
    input::{Input, Split},
};

/// Retains the source document until its admitted child transfer completes.
pub struct Project<'d> {
    pub(in crate::segment) doc: Document<'d>,
    pub(in crate::segment) parts: Option<Split<'d>>,
    field: usize,
    error: Option<Result<(), crate::parsing::Error<'d>>>,
}

impl<'d> Project<'d> {
    pub(in crate::segment) fn new(doc: Document<'d>, field: usize) -> Self {
        Self {
            doc,
            parts: None,
            field,
            error: None,
        }
    }

    pub(in crate::segment) fn with_parts(doc: Document<'d>, parts: Split<'d>) -> Self {
        Self {
            doc,
            parts: Some(parts),
            field: 0,
            error: None,
        }
    }

    fn try_step(&mut self, budget: &mut usize) -> crate::Result<Option<Input<'d>>> {
        if self.parts.is_none() {
            let value = self.doc.field(self.field)?.ok_or(crate::Error::Invalid)?;
            self.parts = Some(value.split()?);
        }
        match &mut self.parts {
            Some(parts) => parts.step(&self.doc.input, budget),
            None => Ok(None),
        }
    }
}

// SAFETY: Pending returns the same owner; terminal projection consumes its exact fields.
unsafe impl<'d> segment::raw::Materialize<'d, (Document<'d>, Admitted<'d>)> for Project<'d> {
    fn release(&mut self, budget: &mut usize) -> Poll<()> {
        self.error.get_or_insert(Ok(()));
        if let Some(parts) = &mut self.parts
            && parts.release(budget).is_pending()
        {
            return Poll::Pending;
        }
        self.doc.retire(budget)
    }

    fn step<'a>(
        mut owner: slot::Occupied<'a, Self>,
        budget: NonZero<usize>,
    ) -> Outcome<'d, slot::Occupied<'a, Self>, (Document<'d>, Admitted<'d>)> {
        let state = owner.get_mut();
        let mut left = budget.get();
        if state.error.is_some() {
            if segment::raw::Materialize::release(state, &mut left).is_pending() {
                return Outcome::Pending(owner);
            }
            return match state.error.take() {
                Some(Err(error)) => Outcome::Failed(error),
                error => {
                    state.error = error;
                    Outcome::Pending(owner)
                }
            };
        }
        match state.try_step(&mut left) {
            Ok(None) => Outcome::Pending(owner),
            Ok(Some(input)) => Outcome::Ready(segment::raw::project(owner, input)),
            Err(error) => {
                state.error = Some(Err(error.into()));
                Outcome::Pending(owner)
            }
        }
    }
}
