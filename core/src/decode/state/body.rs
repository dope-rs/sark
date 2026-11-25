use crate::{body::Policy, decode::state};

/// One route payload retaining its exact execution and completion state.
pub enum Value<F: state::Set, P: Policy> {
    SyncOpen(F::SyncOpen<P>),
    SyncFinished(F::SyncFinished<P>),
    TaskOpen(F::TaskOpen),
    TaskFinished(F::TaskFinished),
    DuplexOpen(F::DuplexOpen),
    DuplexFinished(F::DuplexFinished),
    UnsupportedOpen(F::UnsupportedOpen),
    UnsupportedFinished(F::UnsupportedFinished),
}

pub enum Mut<'a, F: state::Set, P: Policy> {
    SyncOpen(&'a mut F::SyncOpen<P>),
    SyncFinished(&'a mut F::SyncFinished<P>),
    TaskOpen(&'a mut F::TaskOpen),
    TaskFinished(&'a mut F::TaskFinished),
    DuplexOpen(&'a mut F::DuplexOpen),
    DuplexFinished(&'a mut F::DuplexFinished),
    UnsupportedOpen(&'a mut F::UnsupportedOpen),
    UnsupportedFinished(&'a mut F::UnsupportedFinished),
}

/// Terminal operation over route payloads that does not consume route identity.
pub trait Fold<F: state::Set>: Sized {
    type Output;

    fn apply<P: Policy>(self, value: Value<F, P>) -> Self::Output;
}

pub trait Inspect<F: state::Set>: Sized {
    type Output;
    fn apply<P: Policy>(self, value: Mut<'_, F, P>) -> Self::Output;
}

/// Consuming route dispatch that explicitly discards route identity.
pub trait Flow<F: state::Set>: Sized {
    fn fold<V: Fold<F>>(self, visit: V) -> V::Output;
    fn inspect<V: Inspect<F>>(&mut self, visit: V) -> V::Output;
}

impl<F: state::Set> Flow<F> for core::convert::Infallible {
    fn fold<V: Fold<F>>(self, _: V) -> V::Output { match self {} }
    fn inspect<V: Inspect<F>>(&mut self, _: V) -> V::Output { match *self {} }
}
