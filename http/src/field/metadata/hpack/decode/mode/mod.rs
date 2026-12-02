use core::convert::Infallible;

use crate::field::{
    Indexing,
    metadata::{block, section::rules, strings::Cursor},
};

use super::{self as decode, limit};

pub(in crate::field::metadata) mod store;
pub(super) use store::Store;

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Index {
    Plain,
    Never,
    Indexed,
}

impl Index {
    pub(super) fn indexing(self) -> Indexing {
        match self {
            Self::Never => Indexing::Never,
            Self::Plain | Self::Indexed => Indexing::Allowed,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Facts {
    pub(super) len: usize,
    pub(super) index: Index,
}

pub(super) struct Discard;

pub(super) enum Route<'a, D, S> {
    Retain,
    Count,
    Validate,
    Direct(&'a mut D),
    Scratch(&'a mut S),
}

#[derive(Clone, Copy)]
pub(super) enum NameRoute {
    Retain,
    Count,
}

pub(super) struct Name<'a> {
    pub(super) span: Option<block::Named<'a>>,
    pub(super) facts: Facts,
}

pub(super) struct Field<'a> {
    pub(super) name: block::Named<'a>,
    pub(super) value: Value<'a>,
}

#[derive(Clone, Copy)]
pub(super) enum Value<'a> {
    Retained(block::Valued<'a>),
    Counted(usize),
}

impl<'a> Value<'a> {
    pub(super) const fn new(value: Option<block::Valued<'a>>, len: usize) -> Self {
        match value {
            Some(value) => Self::Retained(value),
            None => Self::Counted(len),
        }
    }
    pub(super) const fn len(self) -> usize {
        match self {
            Self::Retained(value) => value.span().len(),
            Self::Counted(len) => len,
        }
    }
}

pub(super) trait Kind {
    type Sink;
    type Active;
    type Direct;
    type Scratch;
    type Error: From<decode::Error>;

    fn new() -> Self;
    fn name(&self) -> NameRoute;
    fn facts(active: &Self::Active) -> Facts;
    fn route(active: &mut Self::Active) -> Route<'_, Self::Direct, Self::Scratch>;
    fn validate(sink: &mut Self::Sink, value: block::Validation);
    fn begin(sink: &mut Self::Sink, name: Name<'_>) -> Result<Self::Active, Self::Error>;
    fn field<A: rules::Push>(
        sink: &mut Self::Sink,
        budget: &mut limit::Budget,
        name: block::Named<'_>,
        value: block::Valued<'_>,
    ) -> Result<(), Self::Error>;
    fn finish<A: rules::Push>(
        active: Self::Active,
        sink: &mut Self::Sink,
        budget: &mut limit::Budget,
        field: Field<'_>,
    ) -> Result<(), Self::Error>;
    fn string(
        field: &mut Self::Direct,
        sink: &mut Self::Sink,
        string: &mut Cursor,
        input: &[u8],
    ) -> Result<(), Self::Error>;
    fn scratch_string(
        field: &mut Self::Scratch,
        string: &mut Cursor,
        input: &[u8],
    ) -> Result<(), Self::Error>;
    fn rollback(active: Self::Active, sink: &mut Self::Sink);
    fn failed<T>(
        table: T,
        active: Self::Active,
        sink: &mut Self::Sink,
        error: Self::Error,
    ) -> Self::Error {
        drop(table);
        Self::rollback(active, sink);
        error
    }
}

impl Kind for Discard {
    type Sink = ();
    type Active = Facts;
    type Direct = Infallible;
    type Scratch = Infallible;
    type Error = decode::Error;

    fn new() -> Self {
        Self
    }
    fn name(&self) -> NameRoute {
        NameRoute::Count
    }
    fn facts(active: &Facts) -> Facts {
        *active
    }
    fn route(_: &mut Facts) -> Route<'_, Infallible, Infallible> {
        Route::Count
    }
    fn validate(_: &mut (), _: block::Validation) {}
    fn begin(_: &mut (), name: Name<'_>) -> Result<Facts, decode::Error> {
        Ok(name.facts)
    }
    fn field<A: rules::Push>(
        _: &mut (),
        budget: &mut limit::Budget,
        name: block::Named<'_>,
        value: block::Valued<'_>,
    ) -> Result<(), decode::Error> {
        budget.admit(name.span().len(), value.span().len());
        Ok(())
    }
    fn finish<A: rules::Push>(
        active: Facts,
        _: &mut (),
        budget: &mut limit::Budget,
        field: Field<'_>,
    ) -> Result<(), decode::Error> {
        budget.admit(active.len, field.value.len());
        Ok(())
    }
    fn string(
        field: &mut Infallible,
        _: &mut (),
        _: &mut Cursor,
        _: &[u8],
    ) -> Result<(), decode::Error> {
        match *field {}
    }
    fn scratch_string(
        field: &mut Infallible,
        _: &mut Cursor,
        _: &[u8],
    ) -> Result<(), decode::Error> {
        match *field {}
    }
    fn rollback(_: Facts, _: &mut ()) {}
}
