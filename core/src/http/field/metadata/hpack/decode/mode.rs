use core::convert::Infallible;

use crate::http::field::{
    Indexing,
    metadata::{block, section::rules, strings::Cursor},
};

use crate::http::field::metadata::hpack::decode::{
    self, decoder::lookup, limit, strings::Retention,
};
use crate::http::payload::compress::dynamic::insert::stages;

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

pub enum Mode<R, D, S> {
    Validate,
    IndexOnly,
    Buffered(R),
    Direct(D),
    Scratch(S),
}

pub(super) enum Route<'a, D, S, C> {
    Retain,
    Count,
    Validate(C),
    Direct(&'a mut D),
    Scratch(&'a mut S),
}

pub(super) enum Record<'a> {
    Retained(block::Named<'a>, block::Valued<'a>),
    Counted(usize),
}

impl Record<'_> {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Retained(_, value) => value.span().len(),
            Self::Counted(len) => *len,
        }
    }
}

pub(super) trait Output<M: Kind> {
    fn write(&mut self, sink: &mut M, cursor: &mut Cursor, bytes: &[u8]) -> Result<(), M::Error>;
}

impl Output<()> for Infallible {
    fn write(&mut self, _: &mut (), _: &mut Cursor, _: &[u8]) -> Result<(), decode::Error> {
        match *self {}
    }
}

pub(super) trait Kind: Sized {
    type Active;
    type Direct: Output<Self>;
    type Scratch: Output<Self>;
    type Check;
    type Error: From<decode::Error>;

    const RETENTION: Retention;
    fn facts(active: &Self::Active) -> Facts;
    fn route(active: &mut Self::Active) -> Route<'_, Self::Direct, Self::Scratch, Self::Check>;
    fn validate(sink: &mut Self, check: Self::Check, value: block::Validation);
    fn begin(
        sink: &mut Self,
        span: Option<block::Named<'_>>,
        facts: Facts,
    ) -> Result<Self::Active, Self::Error>;
    fn field<A: rules::Push>(
        sink: &mut Self,
        budget: &mut limit::Budget,
        table: &stages::Ready,
        index: usize,
    ) -> Result<(), Self::Error>;
    fn finish<A: rules::Push>(
        active: Self::Active,
        sink: &mut Self,
        budget: &mut limit::Budget,
        record: Record<'_>,
    ) -> Result<(), Self::Error>;
    fn discard<T>(table: T, active: Self::Active, sink: &mut Self);
    fn failed<T>(
        table: T,
        active: Self::Active,
        sink: &mut Self,
        error: Self::Error,
    ) -> Self::Error {
        Self::discard(table, active, sink);
        error
    }
}

impl Kind for () {
    type Active = Facts;
    type Direct = Infallible;
    type Scratch = Infallible;
    type Check = Infallible;
    type Error = decode::Error;

    const RETENTION: Retention = Retention::Counted;
    fn facts(active: &Facts) -> Facts {
        *active
    }
    fn route(_: &mut Facts) -> Route<'_, Infallible, Infallible, Infallible> {
        Route::Count
    }
    fn validate(_: &mut (), check: Infallible, _: block::Validation) {
        match check {}
    }
    fn begin(
        _: &mut (),
        _: Option<block::Named<'_>>,
        facts: Facts,
    ) -> Result<Facts, decode::Error> {
        Ok(facts)
    }
    fn field<A: rules::Push>(
        _: &mut (),
        budget: &mut limit::Budget,
        table: &stages::Ready,
        index: usize,
    ) -> Result<(), decode::Error> {
        let (name, value) = lookup::get(table, index)?;
        budget.admit(name.span().len(), value.span().len());
        Ok(())
    }
    fn finish<A: rules::Push>(
        active: Facts,
        _: &mut (),
        budget: &mut limit::Budget,
        record: Record<'_>,
    ) -> Result<(), decode::Error> {
        budget.admit(active.len, record.len());
        Ok(())
    }
    fn discard<T>(table: T, _: Facts, _: &mut ()) {
        drop(table);
    }
}
