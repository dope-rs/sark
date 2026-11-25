use core::{convert::Infallible, ops::ControlFlow};

use dope::{
    core::driver::{route::Identity, schedule::sequence},
    manifold::network::listener::conn,
};
use o3::buffer::{resident, segments};
use sark_core::{
    body::{self, Policy, buffered},
    decode::{
        dispatch, exec, request,
        state::{Family, Flow, Map, Slot, TaskSlot},
    },
    life::Observer as _,
    manifold::{stream::Boundary, task::app::Runtime},
};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::Error,
    frame::numbers,
    server::{
        payload::{self, Buffer},
        state,
        state::exchange::{Accepted, Data},
        task::{
            app::drive::Drive,
            ingress::{self, Receiving, Schedule, errors},
            response::{self, input},
            *,
        },
    },
    stream,
};

/// Dispatches a concrete request under the Book that has retained its body.
/// # Safety
/// `input` must retain its original Book custody through fresh or deferred admission.
pub(super) unsafe fn accept<'a, 'd, ID, R, Q, F: rules::Policy>(
    head: Drive<'a, 'd, ID, R, Q>,
    connection: &'a mut crate::conn::machine::Connection<crate::ServerRole, F, resident::Shared<'d>>,
    stream: stream::Key,
    input: <<R::Prepared as request::Prepared<'d>>::Family as Family<'d, R::Prepared>>::State<Accepted<'d>>,
) -> Result<(), Error>
where
    ID: Identity + 'd,
    R: Runtime<'d, Target = Target<'d, ID>>,
    Q: state::Transitions<conn::Id<'d, ID>>,
{
    Dispatch { head, connection, stream }.run(input)
}

struct Dispatch<'a, 'd, ID: Identity + 'd, R, Q, F: rules::Policy>
where
    R: Runtime<'d, Target = Target<'d, ID>>,
{
    head: Drive<'a, 'd, ID, R, Q>,
    connection: &'a mut crate::conn::machine::Connection<crate::ServerRole, F, resident::Shared<'d>>,
    stream: stream::Key,
}

impl<'a, 'd, ID: Identity + 'd, R, Q, F> Dispatch<'a, 'd, ID, R, Q, F>
where
    R: Runtime<'d, Target = Target<'d, ID>>,
    Q: state::Transitions<conn::Id<'d, ID>>,
    F: rules::Policy,
{
    fn run(
        self,
        input: <<R::Prepared as request::Prepared<'d>>::Family as Family<'d, R::Prepared>>::State<
            Accepted<'d>,
        >,
    ) -> Result<(), Error> {
        let (this, input) = match input.map_retain(self) {
            ControlFlow::Continue(parts) => parts,
            ControlFlow::Break(result) => return result,
        };
        let Self { head, connection: _, stream } = this;
        let evidence = head.mode.body(identify(head.conn, stream));
        // SAFETY: dispatch retains this input in its original Book while its
        // generated family chooses the persistent buffered successor.
        unsafe { ingress::raw::try_buffer(head.state.data(), stream, input, evidence) }
    }

    fn duplex(self, input: input::Request<'d, R::Prepared>) {
        let Self { mut head, connection, stream } = self;
        head.queue(connection, stream, response::Response::DuplexOpen { request: input });
    }

    fn unsupported(self, body: Buffer<'d>) {
        let Self { mut head, connection, stream } = self;
        let call = identify(head.conn, stream);
        let release = head.state.body_credit.scope(|mut ledger| {
            // SAFETY: this rejected body remains in the exact admission Book.
            let body = unsafe { ledger.bind(body) };
            body.discard(&mut ledger, head.mode.body(call))
        });
        let error = match release {
            Ok(()) => numbers::ErrorCode::InternalError,
            Err(error) => error.code(),
        };
        head.reset(connection, stream, error);
    }

    fn sync<S: Slot<'d, R::Prepared, Kind = exec::Sync>>(self, slot: S, body: <S::Body as Policy>::Receiving<'d, Data<'d>>) {
        let Self { head, connection, stream } = self;
        // SAFETY: this request remains in dispatch's exact original Book.
        unsafe { response::raw::sync(head, connection, stream, slot, body) };
    }

    fn build<S: TaskSlot<'d, R::Prepared>>(
        self,
        slot: S,
        mode: <S::Request as sark_core::route::Own>::Mode,
        body: Buffer<'d>,
        boundary: Boundary,
    ) -> Result<(), Error>
    where
        <R::Prepared as request::Prepared<'d>>::Family:
            Family<'d, R::Prepared, Native = R::Build, PushError = R::PushError>,
    {
        use sark_core::route::Mode as _;
        let Self { mut head, connection, stream } = self;
        let call = identify(head.conn, stream);
        let start = S::start(slot, head.router.as_ref().get_ref().sequence());
        let (id, build) = match start {
            Ok(build) => build,
            Err(error) => {
                let release = head.state.body_credit.scope(|mut ledger| {
                    let body = unsafe { ledger.bind(body) };
                    body.discard(&mut ledger, head.mode.body(call))
                });
                if let Err(error) = release {
                    head.reset(connection, stream, error.code());
                    return Ok(());
                }
                match error {
                    dispatch::Error::Invalid(reject) =>
                        head.queue(connection, stream, response::Response::Status(reject.status())),
                    dispatch::Error::Busy | dispatch::Error::Sequence(sequence::Exhausted) =>
                        head.reset(connection, stream, numbers::ErrorCode::RefusedStream),
                    dispatch::Error::Pending
                    | dispatch::Error::Moved | dispatch::Error::Unsupported =>
                        head.reset(connection, stream, numbers::ErrorCode::InternalError),
                    dispatch::Error::Body(never) | dispatch::Error::Encode(never) => match never {},
                }
                return Ok(());
            }
        };
        let schedule = if body.len() != 0 || matches!(boundary, Boundary::End) {
            Schedule::Ready
        } else {
            Schedule::Idle
        };
        let (state, storage) = body.inner.into_parts();
        let mut memory = core::mem::MaybeUninit::uninit();
        let mut body = o3::mem::slot::Vacant::new(&mut memory).insert(
            body::stream::Stream::from_parts(state, body::flow::Construction::new(build)),
        );
        let mode = match S::seed(mode, body.get_mut(), storage, boundary) {
            Ok(mode) => mode,
            Err(error) => {
            let release = head.state.body_credit.scope(|mut ledger| unsafe {
                discard_start(body, &mut ledger, head.mode.body(call))
            });
            let mut error = match release {
                Ok(()) => errors::Push::Stream(error),
                Err(release) => errors::Push::StreamRelease { error, release },
            };
            if let Some(observer) = head.mode.observer()
                && let errors::Push::StreamRelease { error, release } = &mut error
            {
                match error {
                    buffered::Transition::Body(error) => observer.diagnostic(error),
                    buffered::Transition::Build(error) => R::observe_push(error, observer),
                }
                observer.diagnostic(release);
            }
            let code = error.code::<R>();
            head.reset(connection, stream, code);
            return Ok(());
            }
        };
        let book = &mut *head.state;
        let selected = {
            let evidence = head.mode.body(call);
            let vacant = match book.incoming.try_vacant(stream) {
                Ok(vacant) => vacant,
                Err(error) => {
                    let release = book.body_credit.scope(|mut ledger| unsafe {
                        discard_start(body, &mut ledger, evidence)
                    });
                    return Err(errors::reject(error, release));
                }
            };
            ingress::Streams::insert(
                vacant, &mut book.build_ready,
                S::native(id, mode.into_native(body.into_inner())), schedule,
            )
        };
        if matches!(boundary, Boundary::End) {
            let result = selected.drive(
                &mut book.body_credit, body::DEFAULT_BUILD_STEP_BUDGET,
                head.router.as_mut(), head.tasks, head.index, head.conn, head.parent,
                head.mode, connection, &mut book.responses,
            );
            if let Some((stream, error)) = result {
                head.reset(connection, stream, error);
            }
        }
        Ok(())
    }
}

impl<'a, 'd, ID: Identity + 'd, R, Q, F: rules::Policy>
    Map<'d, R::Prepared, Accepted<'d>, Receiving<'d>> for Dispatch<'a, 'd, ID, R, Q, F>
where
    R: Runtime<'d, Target = Target<'d, ID>>,
    Q: state::Transitions<conn::Id<'d, ID>>,
{
    type Break = Result<(), Error>;
    type Retained = Self;

    fn sync_open<S: Slot<'d, R::Prepared, Kind = exec::Sync>>(
        self,
        slot: S,
        body: <S::Body as Policy>::Receiving<'d, Data<'d>>,
    ) -> ControlFlow<Self::Break, (Self, S, <S::Body as Policy>::Receiving<'d, Data<'d>>)> {
        ControlFlow::Continue((self, slot, body))
    }

    fn sync_done<S: Slot<'d, R::Prepared, Kind = exec::Sync>>(
        self,
        slot: S,
        body: <S::Body as Policy>::Receiving<'d, Data<'d>>,
    ) -> ControlFlow<Self::Break, (Self, S, Infallible)> {
        self.sync(slot, body);
        ControlFlow::Break(Ok(()))
    }

    fn task_open<S: TaskSlot<'d, R::Prepared>>(
        self,
        slot: S,
        body: Buffer<'d>,
    ) -> ControlFlow<Self::Break, (Self, S, Buffer<'d>)> {
        match <<S::Request as sark_core::route::Own>::Mode as sark_core::route::Mode>::streaming() {
            Some(mode) => ControlFlow::Break(self.build(slot, mode, body, Boundary::More)),
            None => ControlFlow::Continue((self, slot, body)),
        }
    }

    fn task_done<S: TaskSlot<'d, R::Prepared>>(
        self,
        slot: S,
        body: Buffer<'d>,
    ) -> ControlFlow<Self::Break, (Self, S, Infallible)> {
        if let Some(mode) =
            <<S::Request as sark_core::route::Own>::Mode as sark_core::route::Mode>::streaming()
        {
            return ControlFlow::Break(self.build(slot, mode, body, Boundary::End));
        }
        let Self { head, connection, stream } = self;
        unsafe { response::raw::start(head, connection, stream, slot.admit(body)) };
        ControlFlow::Break(Ok(()))
    }

    fn duplex_open<S: Slot<'d, R::Prepared, Prepared = R::Prepared>>(
        self,
        slot: S,
        body: Option<segments::Chain<resident::Shared<'d>>>,
    ) -> ControlFlow<Self::Break, (Self, S, Infallible)> {
        let input = slot.admit::<exec::Duplex, _>(body);
        self.duplex(input::Request::open(input));
        ControlFlow::Break(Ok(()))
    }

    fn duplex_done<S: Slot<'d, R::Prepared, Prepared = R::Prepared>>(
        self,
        slot: S,
        body: Option<segments::Chain<resident::Shared<'d>>>,
    ) -> ControlFlow<Self::Break, (Self, S, Infallible)> {
        let input = slot.admit::<exec::Duplex, _>(body);
        self.duplex(input::Request::finished(input));
        ControlFlow::Break(Ok(()))
    }

    fn reject_open<S: Slot<'d, R::Prepared>>(
        self,
        slot: S,
        body: Buffer<'d>,
    ) -> ControlFlow<Self::Break, (Self, S, Infallible)> {
        drop(slot);
        self.unsupported(body);
        ControlFlow::Break(Ok(()))
    }

    fn reject_done<S: Slot<'d, R::Prepared>>(
        self,
        slot: S,
        body: Buffer<'d>,
    ) -> ControlFlow<Self::Break, (Self, S, Infallible)> {
        drop(slot);
        self.unsupported(body);
        ControlFlow::Break(Ok(()))
    }
}

unsafe fn discard_start<'d, B, O, E>(
    mut body: o3::mem::slot::Occupied<'_, body::stream::Stream<body::flow::Construction<'d, B>>>,
    ledger: &mut body::credit::raw::Ledger<'_, O>,
    evidence: E,
) -> Result<(), payload::Error>
where
    B: sark_core::route::TaskBuild<'d>,
    O: body::credit::Origin,
    E: body::credit::Evidence,
{
    let pointer = core::ptr::from_mut(body.get_mut());
    core::mem::forget(body.into_uninit());
    let loan = unsafe { ledger.bind_mut(&mut *pointer) };
    let release = body::stream::Stream::into_release(unsafe { loan.into_slot() });
    payload::discard(release, ledger, evidence)
}
