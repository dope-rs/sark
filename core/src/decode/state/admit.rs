use core::ops::ControlFlow;

use crate::{
    body::Policy,
    body::admit::{Finished, Open, Track},
    decode::state,
};

pub trait Payload:
    Bodies<TaskOpen: From<Track<Open>>, TaskFinished: From<Track<Finished>>, DuplexOpen: Default>
{
    fn sync_open<P: Policy>(body: Track<Open>) -> Self::SyncOpen<P>;
    fn sync_done<P: Policy>(body: Track<Finished>) -> Self::SyncFinished<P>;
}

impl Payload for state::Admitted {
    fn sync_open<P: Policy>(body: Track<Open>) -> Track<Open> { body }
    fn sync_done<P: Policy>(body: Track<Finished>) -> Track<Finished> { body }
}

pub trait Bodies:
    state::Set<
        UnsupportedOpen = <Self as state::Set>::TaskOpen,
        UnsupportedFinished = <Self as state::Set>::TaskFinished,
        DuplexFinished = <Self as state::Set>::DuplexOpen,
    >
{
}

impl Bodies for state::Routed {}
impl Bodies for state::Admitted {}

pub trait End: Bodies<TaskFinished = <Self as state::Set>::TaskOpen> {
    fn sync<P: Policy>(body: Self::SyncOpen<P>) -> Self::SyncFinished<P>;
}

pub trait Resolve<F: Bodies>: Bodies {
    type Stopped<T>;

    fn sync_open<P: Policy, T, S>(
        outcome: ControlFlow<T, S>,
        body: F::SyncOpen<P>,
    ) -> ControlFlow<Self::Stopped<T>, (S, Self::SyncOpen<P>)>;

    fn sync_done<P: Policy, T, S>(
        outcome: ControlFlow<T, S>,
        body: F::SyncFinished<P>,
    ) -> ControlFlow<Self::Stopped<T>, (S, Self::SyncFinished<P>)>;

    fn open<T, S>(
        outcome: ControlFlow<T, S>,
        body: F::TaskOpen,
    ) -> ControlFlow<Self::Stopped<T>, (S, Self::TaskOpen)>;

    fn finished<T, S>(
        outcome: ControlFlow<T, S>,
        body: F::TaskFinished,
    ) -> ControlFlow<Self::Stopped<T>, (S, Self::TaskFinished)>;

    fn duplex<T, S>(
        outcome: ControlFlow<T, S>,
        body: F::DuplexOpen,
    ) -> ControlFlow<Self::Stopped<T>, (S, Self::DuplexOpen)>;
}

impl Resolve<state::Routed> for state::Admitted {
    type Stopped<T> = T;

    fn sync_open<P: Policy, T, S>(outcome: ControlFlow<T, S>, body: Track<Open>) -> ControlFlow<T, (S, Track<Open>)> {
        ControlFlow::Continue((outcome?, body))
    }

    fn sync_done<P: Policy, T, S>(outcome: ControlFlow<T, S>, body: Track<Finished>) -> ControlFlow<T, (S, Track<Finished>)> {
        ControlFlow::Continue((outcome?, body))
    }

    fn open<T, S>(
        outcome: ControlFlow<T, S>,
        body: Track<Open>,
    ) -> ControlFlow<T, (S, Track<Open>)> {
        ControlFlow::Continue((outcome?, body))
    }

    fn finished<T, S>(
        outcome: ControlFlow<T, S>,
        body: Track<Finished>,
    ) -> ControlFlow<T, (S, Track<Finished>)> {
        ControlFlow::Continue((outcome?, body))
    }

    fn duplex<T, S>(outcome: ControlFlow<T, S>, (): ()) -> ControlFlow<T, (S, ())> {
        ControlFlow::Continue((outcome?, ()))
    }
}
