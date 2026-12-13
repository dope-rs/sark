use std::{
    mem,
    ops::{Deref, DerefMut},
    task::Poll,
};

use crate::json::segment::{Capture, Entry, Field, Fields, Layout, Projection, Row, ValueKind};
use o3::depot::array;

pub trait Table: Default + DerefMut<Target = [Row]> {
    type Draft: Default + Deref<Target = [Row]>;

    fn select(rows: &mut Self::Draft, field: Option<&Field<'_>>) -> Option<Projection>;
    fn insert(rows: &mut Self::Draft, value: Entry);
    fn view(rows: &Self::Draft) -> (&[Row], usize);
    fn take(rows: &mut Self::Draft) -> Self;
    fn cancel(rows: &mut Self::Draft, budget: &mut usize) -> Poll<()>;
    fn retire(&mut self, budget: &mut usize) -> Poll<()>;
}

fn retire<const N: usize>(rows: &mut array::Vec<Row, N>, budget: &mut usize) -> Poll<()> {
    while *budget != 0 && rows.pop().is_some() {
        *budget -= 1;
    }
    if rows.is_empty() {
        Poll::Ready(())
    } else {
        Poll::Pending
    }
}

impl<const N: usize> Table for Fields<N> {
    type Draft = array::Selected<Entry, N>;

    fn select(rows: &mut Self::Draft, field: Option<&Field<'_>>) -> Option<Projection> {
        rows.select(field.map(|item| item.index))?;
        field.map(|item| item.projection)
    }

    fn insert(rows: &mut Self::Draft, value: Entry) {
        if let Some(place) = rows.pending() {
            let retain = value.original().is_some();
            place.insert(value, retain);
        }
    }

    fn view(rows: &Self::Draft) -> (&[Row], usize) {
        (rows, rows.retained())
    }

    fn take(rows: &mut Self::Draft) -> Self {
        Self(mem::take(rows.edit()))
    }

    fn cancel(rows: &mut Self::Draft, budget: &mut usize) -> Poll<()> {
        retire(rows.edit(), budget)
    }

    fn retire(&mut self, budget: &mut usize) -> Poll<()> {
        retire(&mut self.0, budget)
    }
}

#[derive(Default)]
pub(in crate::json::segment) struct Selection<F: Layout> {
    pub(in crate::json::segment) next: usize,
    pub(in crate::json::segment) values: F::Draft,
    pub(in crate::json::segment) comma: bool,
}

impl<F: Layout> Selection<F> {
    pub(in crate::json::segment) fn retained(&self) -> usize {
        F::view(&self.values).1
    }

    pub(in crate::json::segment) fn finish(
        &mut self,
        capture: Capture,
        end: usize,
        kind: ValueKind,
    ) {
        F::insert(&mut self.values, capture.finish(end, kind));
        self.comma = true;
    }
}
