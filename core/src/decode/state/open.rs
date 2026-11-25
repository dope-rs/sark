use core::{convert::Infallible, marker::PhantomData};

use crate::{body::{Policy, receive::Data}, decode::{exec, request, state}};

pub struct Receiving<'d, D, B>(PhantomData<(&'d (), fn() -> (D, B))>);

impl<'d, D: Data<'d>, B> state::Set for Receiving<'d, D, B> {
    type SyncOpen<P: Policy> = P::Receiving<'d, D>;
    type SyncFinished<P: Policy> = Infallible;
    type TaskOpen = B;
    type TaskFinished = Infallible;
    type DuplexOpen = Infallible;
    type DuplexFinished = Infallible;
    type UnsupportedOpen = Infallible;
    type UnsupportedFinished = Infallible;
}

impl<'d, D: Data<'d>, B> Set for Receiving<'d, D, B> {
    type Body = B;
    fn sync_done<P: Policy, T>(never: Infallible) -> T { match never {} }
}

pub type Buffered<'d, P, D, B> =
    <<P as request::Prepared<'d>>::Family as state::Family<'d, P>>::State<Receiving<'d, D, B>>;

/// Route payload family whose only inhabited states are open sync and task bodies.
pub trait Set:
    state::Set<
        TaskOpen = Self::Body,
        TaskFinished = Infallible,
        DuplexOpen = Infallible,
        DuplexFinished = Infallible,
        UnsupportedOpen = Infallible,
        UnsupportedFinished = Infallible,
    >
{
    type Body;
    fn sync_done<P: Policy, T>(never: Self::SyncFinished<P>) -> T;
}

/// Terminal operation that needs the selected route identity.
pub trait Fold<'d, P: request::Prepared<'d>, F: Set>: Sized {
    type Output;

    fn sync<S: state::Slot<'d, P, Kind = exec::Sync>>(self, slot: S, body: F::SyncOpen<S::Body>) -> Self::Output;

    fn task<S: state::TaskSlot<'d, P>>(self, slot: S, body: F::TaskOpen) -> Self::Output;
}
