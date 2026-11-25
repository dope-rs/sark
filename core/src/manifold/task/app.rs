use std::{fmt, mem, pin};

use app::step;
use dope_core::driver;
use driver::schedule::{app, ready};
use ready::task::owner;
use request::admit;
use o3::buffer::{resident, segments::Shape};

use crate::{
    body::Body,
    decode,
    decode::{exec, request},
    duplex,
    manifold::task::{self, Target, response},
    route,
};

/// Binds generated task storage to one driver domain.
pub trait Bind<'d>: Sized
where
    <Self::Runtime as decode::Decode<'d>>::Egress: 'd,
{
    type Target: Target + 'd;
    type Runtime: Runtime<'d, Target = Self::Target>;
    type Error;

    fn try_bind(self, bind: driver::Binding<'d>) -> Result<Self::Runtime, Self::Error>;
}

/// Result of polling one generated multiplexed task.
#[must_use]
#[repr(u8)]
pub enum Turn<'turn, 'd, C = ()> {
    Idle,
    Deferred,
    Pending(step::Receipt<'turn, 'd>),
    PendingReady(step::Receipt<'turn, 'd>),
    Ready(C, step::Receipt<'turn, 'd>),
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Wake {
    Ready,
    Idle,
}

/// Linear monomorphized handoff into one protocol response adapter.
pub trait Handoff<'d, T: Target, F: response::Completion<'d>>: Sized {
    type Ready;

    fn pending(self, target: T);

    /// Transfers the target's sole fixed response after releasing its runtime slot and quota.
    /// This is mutually exclusive with `ready(Event::Head)` for the same target.
    fn complete(self, target: T, id: sark_http::request::Id<'d>, output: F) -> Self::Ready;

    fn head(self, target: T) -> Self::Ready;

    fn chunk<E: fmt::Debug>(
        self,
        target: T,
        item: Result<sark_http::payload::response::dispatch::chunk::Chunk<'d>, E>,
    ) -> Self::Ready;

    fn end(self, target: T) -> Self::Ready;
}

/// Allocation-free task execution selected independently of the protocol.
pub trait Runtime<'d>:
    decode::Decode<'d, 
        Head: request::Head<'d, Start: admit::Start<'d, Self>>,
        Prepared: request::Prepared<'d, Family: crate::decode::state::Family<
            'd, Self::Prepared, Native = Self::Build, PushError = Self::PushError,
        >>,
        Egress: 'd,
    >
    + duplex::Application<'d>
    + Sized
{
    type Task;
    type Fixed: response::Completion<'d>;
    type Build;
    type PushError;
    type StepError: fmt::Debug;
    type Target: Target + 'd;
    type Admission;

    /// Exact unadmitted reason for one owner-lane registration.
    type OwnerCause: fmt::Debug;

    /// Exact reason one owner lane could not be retired.
    type RetireCause: fmt::Debug;

    fn reject_step(error: Self::StepError) -> route::Reject;

    fn reject_push(error: Self::PushError) -> route::Reject;

    fn rejection(error: &task::Error<Self::Admission>) -> route::Reject;

    /// Binds the lane owner of one admitted session, classifying a lane this runtime
    /// does not own or a generation another registration already claimed.
    fn register(
        self: pin::Pin<&Self>,
        owner: owner::Owner<Self::Target>,
    ) -> Result<(), Self::OwnerCause>;

    /// Releases the lane owner of one closed session, classifying a foreign or stale
    /// lane and a generation whose tasks never retired.
    fn try_retire(
        self: pin::Pin<&Self>,
        owner: owner::Owner<Self::Target>,
    ) -> Result<(), Self::RetireCause>;

    fn try_dispatch(
        self: pin::Pin<&mut Self>,
        req: request::Admitted<exec::Task, Self::Prepared, Body<Shape<resident::Shared<'d>>>>,
        target: Self::Target,
        owner: owner::Owner<Self::Target>,
        parent: ready::Target<'d>,
    ) -> Result<Self::Task, task::Error<Self::Admission>>;

    fn sequence(&self) -> &<<Self::Prepared as request::Prepared<'d>>::Family
        as crate::decode::state::Family<'d, Self::Prepared>>::Sequence;

    fn max_body(build: &mut Self::Build) -> usize;
    fn try_end(build: &mut Self::Build) -> Result<(), crate::body::Error>;

    fn observe_push<C: Copy, S: Copy, O: crate::life::Observer<C, S>>(
        error: &mut Self::PushError,
        observer: &mut O,
    );

    fn try_push<D, O, E>(
        loan: &mut crate::body::credit::Loan<&mut Self::Build, O>,
        ledger: &mut crate::body::credit::raw::Ledger<'_, O>,
        event: &mut E,
        input: D,
        request: crate::body::credit::Limits,
        connection: crate::body::credit::Limits,
    ) -> crate::body::stream::Push<D, Self::PushError, D>
    where
        O: crate::body::credit::Origin,
        E: crate::body::credit::Evidence,
        D: crate::body::receive::Data<
            'd,
            Storage: crate::body::buffered::Store<
                'd, Output = o3::buffer::segments::Shape<o3::buffer::resident::Shared<'d>>,
            >,
        >;

    fn try_step<'a, O: crate::body::credit::Origin, E: crate::body::credit::Evidence>(
        loan: crate::body::credit::Loan<&'a mut Self::Build, O>,
        ledger: &mut crate::body::credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: core::num::NonZero<usize>,
    ) -> crate::body::stream::Drive<
        crate::body::credit::Loan<&'a mut Self::Build, O>,
        Self::StepError,
    >
    where
        Self: 'a;

    fn try_admit<'a, O: crate::body::credit::Origin, E: crate::body::credit::Evidence>(
        ready: crate::body::Ready<crate::body::credit::Loan<&'a mut Self::Build, O>>,
        ledger: &mut crate::body::credit::raw::Ledger<'_, O>,
        event: E,
    ) -> Result<
        crate::body::Ready<&'a mut Self::Build, true>,
        (crate::body::credit::Loan<&'a mut Self::Build, O>, E, crate::body::Error),
    >
    where
        Self: 'a;

    fn release<O: crate::body::credit::Origin>(
        loan: crate::body::credit::Loan<o3::mem::slot::Occupied<'_, Self::Build>, O>,
    ) -> crate::body::credit::Release<O>;

    fn drop_ready(
        ready: crate::body::Ready<o3::mem::slot::Occupied<'_, Self::Build>, true>,
    );

    fn try_built(
        self: pin::Pin<&mut Self>,
        output: crate::body::Ready<o3::mem::slot::Occupied<'_, Self::Build>, true>,
        target: Self::Target,
        owner: owner::Owner<Self::Target>,
        parent: ready::Target<'d>,
    ) -> Result<Self::Task, task::Error<Self::Admission>>;

    fn drive<'turn, H: Handoff<'d, Self::Target, Self::Fixed>>(
        self: pin::Pin<&mut Self>,
        scope: owner::Scope<Self::Target>,
        work: app::Work<'turn, 'd>,
        driver: &mut driver::Context<'_, 'd>,
        sink: H,
    ) -> Turn<'turn, 'd, H::Ready>;

    fn consume<D: response::Destination<'d>>(
        self: pin::Pin<&mut Self>,
        task: &Self::Task,
        destination: D,
    ) -> response::Access<D::Done>;

    fn resume(self: pin::Pin<&mut Self>, task: &Self::Task) -> response::Access<()>;

    fn has_work(self: pin::Pin<&Self>, scope: owner::Scope<Self::Target>) -> bool;

    fn wake(self: pin::Pin<&mut Self>, scope: owner::Scope<Self::Target>) {
        let _ = Self::try_wake(self, scope);
    }

    fn try_wake(self: pin::Pin<&mut Self>, scope: owner::Scope<Self::Target>) -> Wake;

    fn cancel(self: pin::Pin<&mut Self>, task: Self::Task);
}

const _: () = assert!(mem::size_of::<Turn<'static, 'static>>() == 1);
