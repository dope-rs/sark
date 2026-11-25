use core::{marker::PhantomData, ops::ControlFlow};

use crate::{
    body::Policy,
    body::admit::{Finished, Open, Track},
    decode::{exec, request},
};

pub mod admit;
pub mod body;
pub mod open;
mod uniform;

pub use uniform::Uniform;

pub struct Uniforms<P>(PhantomData<fn() -> P>);

pub struct Received<'d>(PhantomData<&'d ()>);

impl<'d> Set for Received<'d> {
    type SyncOpen<B: Policy> = core::convert::Infallible;
    type SyncFinished<B: Policy> = B::Received<'d>;
    type TaskOpen = core::convert::Infallible;
    type TaskFinished = core::convert::Infallible;
    type DuplexOpen = core::convert::Infallible;
    type DuplexFinished = core::convert::Infallible;
    type UnsupportedOpen = core::convert::Infallible;
    type UnsupportedFinished = core::convert::Infallible;
}

pub type Ready<'d, P> = <<P as request::Prepared<'d>>::Family as Family<'d, P>>::State<Received<'d>>;

/// Payload family carried by each route state.
pub trait Set {
    type SyncOpen<B: Policy>;
    type SyncFinished<B: Policy>;
    type TaskOpen;
    type TaskFinished;
    type DuplexOpen;
    type DuplexFinished;
    type UnsupportedOpen;
    type UnsupportedFinished;
}

/// Route selected before its guard runs.
pub enum Routed {}

impl Set for Routed {
    type SyncOpen<B: Policy> = Track<Open>;
    type SyncFinished<B: Policy> = Track<Finished>;
    type TaskOpen = Track<Open>;
    type TaskFinished = Track<Finished>;
    type DuplexOpen = ();
    type DuplexFinished = ();
    type UnsupportedOpen = Track<Open>;
    type UnsupportedFinished = Track<Finished>;
}

/// Route selected after its guard admits it.
pub enum Admitted {}

impl Set for Admitted {
    type SyncOpen<B: Policy> = Track<Open>;
    type SyncFinished<B: Policy> = Track<Finished>;
    type TaskOpen = Track<Open>;
    type TaskFinished = Track<Finished>;
    type DuplexOpen = ();
    type DuplexFinished = ();
    type UnsupportedOpen = Track<Open>;
    type UnsupportedFinished = Track<Finished>;
}

/// One tagless route payload belonging to an aggregate prepared request.
pub trait Slot<'d, P: request::Prepared<'d>>: Sized {
    type Body: Policy;
    type Kind: exec::Kind;
    type Prepared;

    fn prepare(self) -> Self::Prepared;

    fn open<F: Set>(self, body: <Self::Kind as exec::Kind>::Open<F, Self::Body>) -> <P::Family as Family<'d, P>>::State<F>;
    fn finished<F: Set>(self, body: <Self::Kind as exec::Kind>::Finished<F, Self::Body>) -> <P::Family as Family<'d, P>>::State<F>;

    fn admit<K, B>(self, body: B) -> request::Admitted<K, Self::Prepared, B> {
        request::Admitted::new(self.prepare(), body)
    }
}

pub trait TaskSlot<'d, P: request::Prepared<'d>>: Slot<'d, P, Kind = exec::Task, Prepared = P> {
    type Request: crate::route::Own;

    fn start(
        self,
        sequence: &<P::Family as Family<'d, P>>::Sequence,
    ) -> Result<
        (sark_http::request::Id<'d>, <Self::Request as crate::route::Own>::TaskBuilder<'d>),
        crate::decode::dispatch::Error<core::convert::Infallible, core::convert::Infallible, crate::route::Reject>,
    >;

    fn native(
        id: sark_http::request::Id<'d>,
        value: <<Self::Request as crate::route::Own>::Mode as crate::route::Mode>::Native<
            crate::body::stream::Stream<
                crate::body::flow::Construction<
                    'd, <Self::Request as crate::route::Own>::TaskBuilder<'d>,
                >,
            >,
        >,
    ) -> <P::Family as Family<'d, P>>::Native;

    fn seed<S>(
        mode: <Self::Request as crate::route::Own>::Mode,
        value: &mut crate::body::stream::Stream<
            crate::body::flow::Construction<
                'd, <Self::Request as crate::route::Own>::TaskBuilder<'d>,
            >,
        >,
        storage: Option<S>,
        boundary: crate::manifold::stream::Boundary,
    ) -> Result<
        <Self::Request as crate::route::Own>::Mode,
        crate::body::buffered::Transition<<P::Family as Family<'d, P>>::PushError>,
    >
    where
        S: crate::body::buffered::Store<
            'd, Output = o3::buffer::segments::Shape<o3::buffer::resident::Shared<'d>>,
        >;
}

pub struct Whole<P>(P);

impl<P> Whole<P> {
    pub const fn new(prep: P) -> Self {
        Self(prep)
    }
}

impl<'d, P: request::Prepared<'d, Family = Uniforms<P>>> Slot<'d, P> for Whole<P> {
    type Body = crate::body::Segmented;
    type Kind = exec::Sync;
    type Prepared = P;

    fn prepare(self) -> P {
        self.0
    }

    fn open<F: Set>(self, body: F::SyncOpen<Self::Body>) -> Uniform<P, F> {
        Uniform::new(self.0, request::Body::Open(body))
    }

    fn finished<F: Set>(self, body: F::SyncFinished<Self::Body>) -> Uniform<P, F> {
        Uniform::new(self.0, request::Body::Finished(body))
    }
}

/// Consuming route-state transformation.
pub trait Map<'d, P: request::Prepared<'d>, F: Set, G: Set>: Sized {
    type Break;
    type Retained;

    fn sync_open<S: Slot<'d, P, Kind = exec::Sync>>(
        self,
        slot: S,
        body: F::SyncOpen<S::Body>,
    ) -> ControlFlow<Self::Break, (Self::Retained, S, G::SyncOpen<S::Body>)>;

    fn sync_done<S: Slot<'d, P, Kind = exec::Sync>>(
        self,
        slot: S,
        body: F::SyncFinished<S::Body>,
    ) -> ControlFlow<Self::Break, (Self::Retained, S, G::SyncFinished<S::Body>)>;

    fn task_open<S: TaskSlot<'d, P>>(
        self,
        slot: S,
        body: F::TaskOpen,
    ) -> ControlFlow<Self::Break, (Self::Retained, S, G::TaskOpen)>;

    fn task_done<S: TaskSlot<'d, P>>(
        self,
        slot: S,
        body: F::TaskFinished,
    ) -> ControlFlow<Self::Break, (Self::Retained, S, G::TaskFinished)>;

    fn duplex_open<S: Slot<'d, P, Kind = exec::Duplex, Prepared = P>>(
        self,
        slot: S,
        body: F::DuplexOpen,
    ) -> ControlFlow<Self::Break, (Self::Retained, S, G::DuplexOpen)>;

    fn duplex_done<S: Slot<'d, P, Kind = exec::Duplex, Prepared = P>>(
        self,
        slot: S,
        body: F::DuplexFinished,
    ) -> ControlFlow<Self::Break, (Self::Retained, S, G::DuplexFinished)>;

    fn reject_open<S: Slot<'d, P, Kind = exec::Unsupported>>(
        self,
        slot: S,
        body: F::UnsupportedOpen,
    ) -> ControlFlow<Self::Break, (Self::Retained, S, G::UnsupportedOpen)>;

    fn reject_done<S: Slot<'d, P, Kind = exec::Unsupported>>(
        self,
        slot: S,
        body: F::UnsupportedFinished,
    ) -> ControlFlow<Self::Break, (Self::Retained, S, G::UnsupportedFinished)>;
}

/// Terminal consumption of one selected route state.
///
/// Unlike [`Map`], a fold cannot produce another route state and therefore
/// needs neither an uninhabited payload family nor a `ControlFlow` fallback.
pub trait Fold<'d, P: request::Prepared<'d>, F: Set>: Sized {
    type Output;

    fn sync_open<S: Slot<'d, P, Kind = exec::Sync>>(self, slot: S, body: F::SyncOpen<S::Body>) -> Self::Output;

    fn sync_done<S: Slot<'d, P, Kind = exec::Sync>>(self, slot: S, body: F::SyncFinished<S::Body>) -> Self::Output;

    fn task_open<S: TaskSlot<'d, P>>(self, slot: S, body: F::TaskOpen) -> Self::Output;

    fn task_done<S: TaskSlot<'d, P>>(self, slot: S, body: F::TaskFinished) -> Self::Output;

    fn duplex_open<S: Slot<'d, P, Kind = exec::Duplex, Prepared = P>>(self, slot: S, body: F::DuplexOpen) -> Self::Output;

    fn duplex_done<S: Slot<'d, P, Kind = exec::Duplex, Prepared = P>>(self, slot: S, body: F::DuplexFinished) -> Self::Output;

    fn reject_open<S: Slot<'d, P, Kind = exec::Unsupported>>(self, slot: S, body: F::UnsupportedOpen) -> Self::Output;

    fn reject_done<S: Slot<'d, P, Kind = exec::Unsupported>>(self, slot: S, body: F::UnsupportedFinished) -> Self::Output;
}

/// One type constructor for every state of the same generated route enum.
pub trait Family<'d, P: request::Prepared<'d>>: Sized {
    type Sequence;
    type Native;
    type PushError;
    type State<F: Set>: Flow<'d, P, F, Family = Self> + body::Flow<F>;
}

/// A route family whose every arm has the same execution kind.
///
/// Generated homogeneous routers implement this capability directly, so a
/// protocol restricted to one execution kind never needs mismatch arms.
pub trait Homogeneous<'d, P: request::Prepared<'d>, K: exec::Kind>: Family<'d, P> {
    fn fold<F, T>(state: Self::State<F>, fold: T) -> T::Output
    where
        F: Set,
        T: exec::Fold<'d, P, F, K>;
}

impl<'d, P: request::Prepared<'d, Family = Uniforms<P>>> Family<'d, P> for Uniforms<P> {
    type Sequence = ();
    type Native = core::convert::Infallible;
    type PushError = core::convert::Infallible;
    type State<F: Set> = Uniform<P, F>;
}

impl<'d, P: request::Prepared<'d, Family = Uniforms<P>>> Homogeneous<'d, P, exec::Sync> for Uniforms<P> {
    fn fold<F, T>(state: Uniform<P, F>, fold: T) -> T::Output
    where
        F: Set,
        T: exec::Fold<'d, P, F, exec::Sync>,
    {
        let (prep, body) = state.into_parts();
        match body {
            request::Body::Open(body) => fold.open(Whole::new(prep), body),
            request::Body::Finished(body) => fold.finished(Whole::new(prep), body),
        }
    }
}

type Mapped<'d, B, R, S, P, G> = ControlFlow<B, (R, <S as Family<'d, P>>::State<G>)>;

/// A generated route enum carrying exactly one route discriminant.
pub trait Flow<'d, P: request::Prepared<'d>, F: Set>: Sized {
    type Family: Family<'d, P>;

    fn map_retain<G: Set, M: Map<'d, P, F, G>>(
        self,
        map: M,
    ) -> Mapped<'d, M::Break, M::Retained, Self::Family, P, G>;

    fn map<G: Set, M: Map<'d, P, F, G, Retained = ()>>(
        self,
        map: M,
    ) -> ControlFlow<M::Break, <Self::Family as Family<'d, P>>::State<G>> {
        self.map_retain(map).map_continue(|((), state)| state)
    }

    fn fold<T: Fold<'d, P, F>>(self, fold: T) -> T::Output;

    /// Retags an open route arm as finished while retaining the same route,
    /// slot, payload owner, and generated-family discriminant storage.
    fn finish(self) -> Result<Self, Self>
    where
        F: admit::End;

    fn fold_open<V: open::Fold<'d, P, F>>(self, visit: V) -> V::Output
    where
        F: open::Set;

}

/// Consuming unguarded transition into the application's admitted family.
pub trait Admission<'d, P: request::Prepared<'d>, G: admit::Payload>: Sized {
    type Output;

    fn admit(self) -> Self::Output;
}
