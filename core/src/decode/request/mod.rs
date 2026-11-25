use core::{convert::Infallible, marker::PhantomData};

use o3::mem::Rejected;

use crate::{
    body,
    decode::{exec, state},
    manifold::stream::Boundary,
};

pub mod admit;

/// A selected request whose guard has admitted it.
#[must_use]
#[repr(C)]
pub struct Admitted<K, P, B> {
    prepared: P,
    body: B,
    kind: PhantomData<fn() -> K>,
}

impl<K, P, B> Admitted<K, P, B> {
    pub(in crate::decode) const fn new(prepared: P, body: B) -> Self {
        Self {
            prepared,
            body,
            kind: PhantomData,
        }
    }

    pub const fn body(&self) -> &B {
        &self.body
    }

    pub const fn body_mut(&mut self) -> &mut B {
        &mut self.body
    }

    pub fn into_body(self) -> B {
        self.body
    }

    pub fn try_map_body<T, E>(
        self,
        f: impl FnOnce(B) -> Result<T, E>,
    ) -> Result<Admitted<K, P, T>, Failure<K, P, E>> {
        match f(self.body) {
            Ok(body) => Ok(Admitted::new(self.prepared, body)),
            Err(error) => Err(Failure::new(error, self.prepared)),
        }
    }
}

impl<P, B> Admitted<exec::Duplex, P, B> {
    pub fn build<T, E>(self, f: impl FnOnce(P) -> Result<T, E>) -> Result<(T, B), (E, B)> {
        match f(self.prepared) {
            Ok(value) => Ok((value, self.body)),
            Err(error) => Err((error, self.body)),
        }
    }
}

impl<K, P, S> Admitted<K, P, body::Body<S>> {
    pub const fn prepared(&self) -> &P {
        &self.prepared
    }
}

impl<P, B> Admitted<exec::Task, P, B> {
    pub fn into_parts(self) -> (P, B) {
        (self.prepared, self.body)
    }
}

/// Failed body transformation that returns the exact selected request owner.
#[must_use]
#[derive(Debug)]
pub struct Failure<K, P, E> {
    error: E,
    prepared: P,
    kind: PhantomData<fn() -> K>,
}

impl<K, P, E> Failure<K, P, E> {
    const fn new(error: E, prepared: P) -> Self {
        Self {
            error,
            prepared,
            kind: PhantomData,
        }
    }

    pub const fn error(&self) -> &E {
        &self.error
    }

    /// Ends the rejected request owner and returns the transformation failure.
    pub fn discard(self) -> E {
        self.error
    }

    pub fn into_parts(self) -> (E, P) {
        (self.error, self.prepared)
    }
}

pub enum Body<O, F = O> {
    Open(O),
    Finished(F),
}

/// A routed request proved not to require response-capable admission.
#[must_use]
pub struct Plain<T>(T);

impl<T> Plain<T> {
    #[doc(hidden)]
    pub const fn new(state: T) -> Self {
        Self(state)
    }

    pub fn into_state(self) -> T {
        self.0
    }
}

/// A routed request carrying the exact method required by its selected guard.
#[must_use]
pub struct Guarded<T> {
    state: T,
}

impl<T> Guarded<T> {
    #[doc(hidden)]
    pub const fn new(state: T) -> Self {
        Self { state }
    }

    pub fn state_mut(&mut self) -> &mut T {
        &mut self.state
    }

    pub fn into_state(self) -> T {
        self.state
    }
}

/// Route-selected admission contract for an application containing both
/// guarded and unguarded routes.
#[must_use]
pub enum Start<U, G> {
    Plain(Plain<U>),
    Guarded(Guarded<G>),
}

impl<U, G> Start<U, G> {
    #[doc(hidden)]
    pub const fn plain(state: U) -> Self {
        Self::Plain(Plain::new(state))
    }

    #[doc(hidden)]
    pub const fn guarded(state: G) -> Self {
        Self::Guarded(Guarded::new(state))
    }
}

pub trait Selection {
    type Routed;
    type Deferred<T>;
}

impl<U> Selection for Plain<U> {
    type Routed = Infallible;
    type Deferred<T> = Infallible;
}

impl<G> Selection for Guarded<G> {
    type Routed = G;
    type Deferred<T> = T;
}

impl<U, G> Selection for Start<U, G> {
    type Routed = G;
    type Deferred<T> = T;
}

/// Selected head that consumes its body plan into an executable request.
pub trait Head<'d>: Sized {
    type Prepared: Prepared<'d>;
    type Start: Selection;

    fn try_start(
        self,
        limit: usize,
        boundary: Boundary,
    ) -> Result<Self::Start, Rejected<Self, body::Error>>;
}

/// Request facts that remain after body-plan admission.
pub trait Prepared<'d>: Sized {
    type Execution: exec::Set;
    type Family: state::Family<'d, Self>;
}

/// A prepared request whose generated family contains only synchronous arms.
pub trait Synchronous<'d>:
    Prepared<'d, Execution = exec::Sync, Family: state::Homogeneous<'d, Self, exec::Sync>>
{
}

impl<'d, P> Synchronous<'d> for P
where
    P: Prepared<'d, Execution = exec::Sync>,
    P::Family: state::Homogeneous<'d, P, exec::Sync>,
{
}

const _: () = {
    type Body = body::Body<()>;
    type Completed = Admitted<exec::Task, (), Body>;
    assert!(core::mem::size_of::<Completed>() == core::mem::size_of::<Body>());
    assert!(core::mem::align_of::<Completed>() == core::mem::align_of::<Body>());
    assert!(
        core::mem::size_of::<Admitted<exec::Task, usize, usize>>()
            == 2 * core::mem::size_of::<usize>()
    );
};
