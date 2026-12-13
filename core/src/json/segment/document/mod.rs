use std::{mem, task::Poll};

use crate::json::{Error, Result};

pub(super) mod admitted;
pub(super) mod project;
pub(super) mod release;
pub(super) mod value;

use crate::json::segment::{Layout, Project, Release, input::Input, scanner::Released};
use value::Value;

/// Parsed field index that continues to own every original transport segment.
pub struct Document<'d, F: Layout> {
    pub(super) input: Input<'d>,
    pub(super) fields: F,
}

impl<'d, F: Layout> Document<'d, F> {
    pub(super) fn new(input: Input<'d>, fields: F) -> Self {
        Self { input, fields }
    }

    pub(super) fn take(&mut self) -> Self {
        Self::new(
            mem::replace(&mut self.input, Input::empty()),
            mem::take(&mut self.fields),
        )
    }

    /// Retires field slots and input owners within the remaining work budget.
    pub fn retire(&mut self, budget: &mut usize) -> Poll<()> {
        self.drain::<false>(budget, &mut Released::new())
    }

    fn drain<const CREDIT: bool>(&mut self, budget: &mut usize, credit: &mut Released) -> Poll<()> {
        if F::retire(&mut self.fields, budget).is_ready() {
            self.input.drain::<CREDIT>(budget, credit)
        } else {
            Poll::Pending
        }
    }

    /// Ends projection and retains the remaining owners for bounded release.
    pub fn release(self) -> Release<'d, F> {
        Release { document: self }
    }

    /// Borrows one field and its original input after a single table lookup.
    /// A missing field is distinct from an invalid index or a JSON null value.
    pub fn field(&self, field: usize) -> Result<Option<Value<'_, 'd>>> {
        Ok(self
            .fields
            .get(field)
            .ok_or(Error::Invalid)?
            .value
            .as_ref()
            .map(|value| Value::new(&self.input, value)))
    }

    pub fn project<W: Default, K: Copy + Into<usize>>(self, work: W) -> Project<'d, F, W, K> {
        Project::new(self, work)
    }
}
