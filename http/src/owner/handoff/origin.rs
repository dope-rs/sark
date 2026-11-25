use std::marker::PhantomData;

use crate::request::{Id, body};

#[derive(Clone, Copy)]
pub(super) enum Origin<'req, 'd, B = body::Retained<'req, 'd>> {
    Empty(PhantomData<&'req &'d ()>),
    Retained(B),
    Task(Id<'d>),
}
