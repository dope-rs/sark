use o3::buffer::{resident, segments::Shape};
use core::marker::PhantomData;
use sark_core::manifold::task::app;
use std::{mem::MaybeUninit, num::NonZero, pin::Pin, ptr};
use o3::mem::slot;
use dope::core::driver::schedule::ready::{self, task::owner};
use dope_quic::conn::id;
use crate::manifold::server;

use sark_core::{
    body::{self, credit, stream, Ready as Admitted},
    duplex::input::PushError,
    manifold::stream::Boundary,
};

use crate::{
    manifold::{
        encoder,
        requests::{
            self, Error,
            book::input::{Error as InputError, Push},
            duplex,
            entries::{
                self, Entry, Slot,
                live::{Failure, Live},
            },
            exchange, task,
        },
    },
};

mod buffers;
mod response;

#[repr(C)]
struct Payload<T> {
    tag: u8,
    value: T,
}

// The caller retains the selected native slot. Its repr(u8) variant has this
// exact payload type, and its independent tag has already been retired.
pub(in crate::manifold) unsafe fn vacant<'a, T>(tag: *mut u8) -> slot::Vacant<'a, T> {
    let value = unsafe { ptr::addr_of_mut!((*tag.cast::<Payload<MaybeUninit<T>>>()).value) };
    unsafe { slot::Vacant::new(&mut *value) }
}

type Input<'d, A> = sark_core::decode::request::Admitted<
    sark_core::decode::exec::Task,
    <A as sark_core::decode::Decode<'d>>::Prepared,
    body::Body<Shape<resident::Shared<'d>>>,
>;

pub(in crate::manifold) struct Selected<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode, T> {
    live: Live<'a, 'd, A, M>,
    slot: *mut Slot<'d, A, M>,
    field: T,
}

pub(in crate::manifold) enum Output<'d, T, M: dope_quic::stream::release::Mode> {
    Status(sark_http::payload::response::status::Code),
    Active(*mut task::Active<'d, T, M>),
    Prepared(*mut encoder::Pending<'d, M>, bool),
}

pub(in crate::manifold) type Reply<'a, 'd, A, M> =
    Selected<'a, 'd, A, M, Output<'d, <A as app::Runtime<'d>>::Task, M>>;

pub(in crate::manifold) enum Ready<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode> {
    Reply(Reply<'a, 'd, A, M>),
    Duplex(Selected<'a, 'd, A, M, (requests::Id, *mut duplex::State<'d, A::Duplex>)>),
    Dispatch(Selected<'a, 'd, A, M, *mut Input<'d, A>>),
    Built(Selected<'a, 'd, A, M, *mut Admitted<A::Build, true>>),
    Build(
        Selected<
            'a,
            'd,
            A,
            M,
            (
                &'a mut credit::raw::Account,
                *mut A::Build,
            ),
        >,
    ),
}

impl<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode> Live<'a, 'd, A, M> {
    pub(in crate::manifold::requests) fn select(
        mut self,
        account: &'a mut credit::raw::Account,
    ) -> Result<Option<Ready<'a, 'd, A, M>>, requests::Error> {
        let id = self.id();
        let slot = ptr::from_mut(self.entry.get_mut());
        // SAFETY: live owns this root; all selected fields are derived from it.
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        // SAFETY: live owns this slot. Each field pointer is reborrowed from place.
        let output = match unsafe { &mut *place } {
            Entry::Responding(code) => Output::Status(*code),
            Entry::Active(task) => Output::Active(ptr::from_mut(task)),
            Entry::Response(reply) => Output::Prepared(ptr::from_mut(reply), false),
            Entry::Closing(reply) => Output::Prepared(ptr::from_mut(reply), true),
            Entry::Duplex(session) => {
                let field = (id, ptr::from_mut(session));
                return Ok(Some(Ready::Duplex(Selected {
                    live: self,
                    slot,
                    field,
                })));
            }
            Entry::Built(build) => {
                return Ok(Some(Ready::Built(Selected {
                    live: self,
                    slot,
                    field: ptr::from_mut(build),
                })));
            }
            Entry::Deferred(input) => {
                let field = ptr::from_mut(input);
                return Ok(Some(Ready::Dispatch(Selected {
                    live: self,
                    slot,
                    field,
                })));
            }
            Entry::Building(body) => {
                let field = (account, ptr::from_mut(body));
                return Ok(Some(Ready::Build(Selected {
                    live: self,
                    slot,
                    field,
                })));
            }
            Entry::Pending(_) => return Ok(None),
            Entry::Stopped | Entry::Reserved => return Err(requests::Error::Dispatch),
        };
        Ok(Some(Ready::Reply(Selected {
            live: self,
            slot,
            field: output,
        })))
    }
}

// The selected repr(u8) tag is disjoint from its initialized payload.
pub(in crate::manifold) unsafe fn stop<'d, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode>(
    entry: *mut Entry<'d, A, M>,
) {
    unsafe { entry.cast::<u8>().write(entries::slots::STOPPED) };
}

pub(in crate::manifold::requests) unsafe fn take_slot<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode, T>(
    entry: *mut Entry<'d, A, M>,
    value: &'a mut T,
) -> slot::Occupied<'a, T> {
    let value = ptr::from_mut(value).cast::<MaybeUninit<T>>();
    unsafe {
        stop(entry);
        slot::Vacant::new(&mut *value).assume_init()
    }
}

// SAFETY: the caller owns the resident map loan. The field is the sole payload
// of the matched variant and neither pointer has been invalidated since selection.
unsafe fn withdraw<'d, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode, T>(
    entry: *mut Entry<'d, A, M>,
    field: *mut T,
) -> T {
    let owned = unsafe { field.read() };
    unsafe { entry.write(Entry::Stopped) };
    owned
}

impl<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode> Reply<'a, 'd, A, M> {
    pub(in crate::manifold::requests) fn task(self) -> Option<Self> {
        match &self.field {
            Output::Status(_) => None,
            Output::Active(_) | Output::Prepared(..) => Some(self),
        }
    }

    pub(in crate::manifold) fn cancel<const REMOVE: bool, C: Copy, O>(
        self,
        h3: &mut crate::manifold::Session<'d, A::Plan>,
        app: Pin<&mut A>,
        life: &mut O,
        flow: sark_core::life::exchange::Id<C, dope_quic::wire::stream::Id>,
    )
    where
        O: sark_core::life::Mode<C, dope_quic::wire::stream::Id, Retention = M>,
    {
        let id = self.live.id();
        let Self { live, field, .. } = self;
        let mut selected = live.entry.idle();
        let slot = ptr::from_mut(selected.owner.entry.get_mut());
        let finished = unsafe { ptr::addr_of!((*slot).finished).read() };
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        unsafe { stop(place) };
        match field {
            Output::Active(_) => {
                let owner: slot::Occupied<'_, task::Active<'d, A::Task, M>> =
                    unsafe { vacant(place.cast::<u8>()).assume_init() };
                let mut vacant = owner.into_uninit();
                let active = vacant.get_mut().as_mut_ptr();
                std::mem::forget(vacant);
                let task = unsafe { ptr::addr_of_mut!((*active).task).read() };
                let pending = unsafe { ptr::addr_of_mut!((*active).pending).cast::<u8>() };
                server::task::cancel_task(
                    task, unsafe { pending.read() }, app, life, flow,
                );
                unsafe { response::discard_pending::<M, _>(pending, h3.h3_mut(), id) };
            }
            Output::Prepared(_, _) => {
                let response: slot::Occupied<'_, encoder::Pending<'d, M>> =
                    unsafe { vacant(place.cast::<u8>()).assume_init() };
                encoder::Pending::discard(response, h3.h3_mut(), id);
            }
            Output::Status(_) => {}
        }
        if REMOVE || finished {
            selected.owner.entry.discard();
        }
    }
}

impl<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode>
    Selected<'a, 'd, A, M, *mut Input<'d, A>>
{
    pub(in crate::manifold) fn dispatch<const ID: u8>(
        self,
        router: Pin<&mut A>,
        connection: id::Handle<id::Driver<'d>, ID>,
        parent: ready::Target<'d>,
    ) -> task::Dispatch<sark_core::manifold::task::Error<A::Admission>>
    where
        A: app::Runtime<'d, Target = server::Handle<'d, ID>>,
    {
        let id = self.live.id();
        let input = unsafe {
            withdraw(ptr::addr_of_mut!((*self.slot).entry), self.field)
        };
        let result = <A as app::Runtime<'d>>::try_dispatch(
            router,
            input,
            server::Handle::from_request(connection, id),
            owner::Owner::from(connection),
            parent,
        );
        self.live.finish_dispatch(result)
    }
}

impl<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode>
    Selected<'a, 'd, A, M, *mut Admitted<A::Build, true>>
{
    pub(in crate::manifold) fn dispatch<const ID: u8>(
        self,
        router: Pin<&mut A>,
        connection: id::Handle<id::Driver<'d>, ID>,
        parent: ready::Target<'d>,
    ) -> task::Dispatch<sark_core::manifold::task::Error<A::Admission>>
    where
        A: app::Runtime<'d, Target = server::Handle<'d, ID>>,
    {
        let id = self.live.id();
        let ready = unsafe {
            take_slot(ptr::addr_of_mut!((*self.slot).entry), &mut *self.field)
        };
        let result = A::try_built(
            router,
            Admitted::from_slot(ready),
            server::Handle::from_request(connection, id),
            owner::Owner::from(connection),
            parent,
        );
        self.live.finish_dispatch(result)
    }
}

impl<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode>
    Selected<'a, 'd, A, M, (requests::Id, *mut duplex::State<'d, A::Duplex>)>
{
    pub(in crate::manifold::requests::entries) fn poll<R>(
        self,
        run: impl FnOnce(duplex::work::Work<'_, 'd, A::Duplex>) -> R,
    ) -> (Live<'a, 'd, A, M>, R) {
        let (id, field) = self.field;
        // SAFETY: live owns the fixed map slot. Neither it nor any queue root
        // is accessed while the selected duplex fields are borrowed.
        let state = unsafe { &mut *field };
        let result = run(duplex::work::Work::new(
            id,
            &mut state.input,
            &mut state.response,
        ));
        (self.live, result)
    }
}

impl<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode>
    Selected<
        'a,
        'd,
        A,
        M,
        (
            &'a mut credit::raw::Account,
            *mut A::Build,
        ),
    >
{
    pub(in crate::manifold) fn id(&self) -> requests::Id {
        self.live.id()
    }

    pub(in crate::manifold) fn drive<E: credit::Evidence>(
        self,
        budget: NonZero<usize>,
        mut proof: E,
    ) -> entries::Built<A::StepError>
    where
        A: 'a,
    {
        use body::BuildOutcome;
        let Self { live, slot, field: (account, field) } = self;
        let id = live.id();
        let selected = live.entry;
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        account.scope(|mut ledger| {
            // This exact resident field and account came from the same Book.
            let loan = unsafe { ledger.bind_mut(&mut *field) };
            let error = match A::try_step(loan, &mut ledger, &mut proof, budget) {
                stream::Drive::Pending => {
                    selected.ready().rotate();
                    return (BuildOutcome::Pending, None);
                }
                stream::Drive::NeedInput => {
                    selected.idle();
                    return (BuildOutcome::Pending, Some(id));
                }
                stream::Drive::Ready(ready) => {
                    match A::try_admit(ready, &mut ledger, proof) {
                        Ok(ready) => {
                            unsafe { stop(place) };
                            let ready = unsafe { ready.into_slot() }.into_inner();
                            unsafe { place.write(Entry::Built(ready)) };
                            selected.ready().rotate();
                            return (BuildOutcome::Pending, None);
                        }
                        Err((loan, proof, error)) => {
                            unsafe { stop(place) };
                            let loan = unsafe { loan.into_slot() };
                            Failure::admit(&mut ledger, proof, A::release(loan), error)
                        }
                    }
                }
                stream::Drive::Failed { loan, error } => {
                    unsafe { stop(place) };
                    let loan = unsafe { loan.into_slot() };
                    match A::release(loan).try_abandon(&mut ledger, proof) {
                        Ok(()) => Failure::Step(error),
                        Err(release) => Failure::StepRelease {
                            error,
                            release: body::Error::Credit(release),
                        },
                    }
                }
                stream::Drive::Rejected { loan, error } => {
                    unsafe { stop(place) };
                    let loan = unsafe { loan.into_slot() };
                    Failure::admit(&mut ledger, proof, A::release(loan), error)
                }
            };
            selected.idle();
            (BuildOutcome::Failed { key: id, error }, None)
        })
    }
}

/// A selected request slot retaining its exact issuing account identity.
pub(in crate::manifold::requests) struct Credit<
    'a,
    'd,
    A: app::Runtime<'d>,
    M: dope_quic::stream::release::Mode,
    O: credit::Origin,
> {
    live: Live<'a, 'd, A, M>,
    origin: O,
    invariant: PhantomData<fn(O) -> O>,
}

// SAFETY: rebinding retains the same exclusive request slot, queue roots and
// owners; the carrier supplies the exact account origin retained by Credit.
unsafe impl<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode> credit::raw::Bind
    for Live<'a, 'd, A, M>
{
    type Origin = credit::raw::Stored;
    type Bound<O: credit::Origin> = Credit<'a, 'd, A, M, O>;

    unsafe fn bind<O: credit::Origin>(self, origin: O) -> Self::Bound<O> {
        Credit {
            live: self,
            origin,
            invariant: PhantomData,
        }
    }
}

impl<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode, O: credit::Origin> Credit<'a, 'd, A, M, O> {
    pub(in crate::manifold::requests) fn reset<E: credit::Evidence>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        proof: E,
    ) -> Result<exchange::Reset, requests::Error> {
        use exchange::Reset;
        let mut selected = self.live.entry;
        let place = ptr::from_mut(&mut selected.get_mut().entry);
        let result = match unsafe { &mut *place } {
            Entry::Pending(body) => unsafe {
                buffers::try_discard(withdraw(place, body), ledger, proof, self.origin)
            }.map(|()| Reset::Cancelled),
            Entry::Building(body) => {
                let loan = unsafe { ledger.bind_mut(body) };
                unsafe { stop(place) };
                let loan = unsafe { loan.into_slot() };
                A::release(loan).try_abandon(ledger, proof)
                    .map(|()| Reset::Cancelled).map_err(requests::Error::from)
            }
            Entry::Built(body) => {
                let body = unsafe { take_slot(place, body) };
                A::drop_ready(Admitted::from_slot(body));
                Ok(Reset::Cancelled)
            }
            entry @ (Entry::Reserved | Entry::Deferred(_)
                | Entry::Responding(_) | Entry::Duplex(_)) =>
            {
                *entry = Entry::Stopped;
                Ok(Reset::Cancelled)
            }
            Entry::Stopped => Ok(Reset::Missing),
            Entry::Active(_) | Entry::Response(_) | Entry::Closing(_) =>
                return Ok(Reset::Missing),
        };
        selected.remove();
        result
    }

    pub(in crate::manifold::requests) fn try_finish<
        L, E: credit::Evidence, D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv, const ID: u8, const RECONCILE: bool,
    >(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        proof: E,
        h3: &mut crate::manifold::Session<'d, A::Plan>,
        app: &A,
        deadline: &mut D,
        quic: &mut dope_quic::conn::scope::Access<
            '_, ID, B, RECONCILE, o3::buffer::resident::Shared<'d>,
        >,
        now: dope::core::driver::schedule::clock::Moment<'d>,
    ) -> Result<
        exchange::Termination<Result<crate::frame::ErrorCode, crate::conn::Error>>,
        exchange::Error,
    >
    where
        L: sark_core::life::Mode<
            dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, ID>,
            dope_quic::wire::stream::Id,
            Retention = M,
        >,
    {
        use exchange::Termination;

        let id = self.live.id();
        let mut slot = self.live.entry;
        let location = ptr::from_mut(slot.get_mut());
        let place = unsafe { ptr::addr_of_mut!((*location).entry) };
        // SAFETY: the exclusive slot loan covers place and the matched payload.
        match unsafe { &mut *place } {
            Entry::Reserved => {
                slot.remove();
                Ok(Termination::Cancelled)
            }
            Entry::Stopped => {
                slot.remove();
                Ok(Termination::Removed)
            }
            Entry::Active(_) | Entry::Built(_) | Entry::Deferred(_) | Entry::Response(_) | Entry::Closing(_) => {
                Ok(Termination::Retained)
            }
            Entry::Responding(_) => Ok(Termination::InputFinished),
            Entry::Pending(wait) => {
                // SAFETY: wait is the sole payload of this slot and charged to origin.
                match unsafe {
                    buffers::try_finish::<A::Prepared, _, _>(withdraw(place, wait), ledger, proof, self.origin)
                } {
                    Ok(entries::Finished::Sync(request)) => {
                        let method = unsafe { ptr::addr_of!((*location).method).read() };
                        if let Err(error) = D::transition(
                            deadline, id, sark_core::deadline::timeline::Transition::ResponseReady, now,
                        ) {
                            let code = server::deadline::code(error);
                            crate::manifold::close_connection_scoped(quic, code);
                            drop(request);
                            slot.remove();
                            return Ok(Termination::Completed(Err(Ok(code))));
                        }
                        let output: o3::mem::slot::Vacant<'_, encoder::Pending<'d, M>> =
                            unsafe { vacant(place.cast::<u8>()) };
                        let destination = encoder::Encoder::resident::<L, dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, ID>>(
                            h3.h3_mut(), id.target(), method, output,
                            sark_core::manifold::task::response::State::Complete(
                                sark_core::life::Outcome::Completed,
                            ),
                        );
                        match app.try_dispatch(request, destination) {
                            Ok(response) => {
                                unsafe { place.write(Entry::Response(response.into_inner())) };
                                slot.ready();
                                Ok(Termination::Completed(Ok(())))
                            }
                            Err(error) => {
                                slot.remove();
                                Ok(Termination::Completed(Err(error)))
                            }
                        }
                    }
                    Ok(entries::Finished::Task(request)) => {
                        slot.get_mut().entry = Entry::Deferred(request);
                        slot.ready();
                        Ok(Termination::Deferred)
                    }
                    Err(error) => {
                        slot.idle();
                        Err(error)
                    }
                }
            }
            Entry::Building(body) => {
                let result = A::try_end(body);
                drop(proof);
                match result {
                    Ok(()) => {
                        slot.ready();
                        Ok(Termination::InputFinished)
                    }
                    Err(error) => Err(exchange::Error::Request(error.into())),
                }
            }
            Entry::Duplex(state) => {
                state
                    .input
                    .finish()
                    .map_err(|error| exchange::Error::Request(error.into()))?;
                slot.wake_if_idle();
                Ok(Termination::InputFinished)
            }
        }
    }

    pub(in crate::manifold::requests) fn stop<E: credit::Evidence>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        proof: E,
    ) -> Result<exchange::Stop<Reply<'a, 'd, A, M>>, requests::Error> {
        use exchange::Stop;
        let mut selected = self.live.entry;
        let slot = ptr::from_mut(selected.get_mut());
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        let result = match unsafe { &mut *place } {
            Entry::Stopped => return Ok(Stop::Ignored),
            Entry::Active(active) => {
                let field = Output::Active(ptr::from_mut(active));
                return Ok(Stop::Task(Selected { live: Live { entry: selected }, slot, field }));
            }
            Entry::Response(response) => {
                let field = Output::Prepared(ptr::from_mut(response), false);
                return Ok(Stop::Task(Selected { live: Live { entry: selected }, slot, field }));
            }
            Entry::Closing(response) => {
                let field = Output::Prepared(ptr::from_mut(response), true);
                return Ok(Stop::Task(Selected { live: Live { entry: selected }, slot, field }));
            }
            Entry::Built(body) => {
                let body = unsafe { take_slot(place, body) };
                A::drop_ready(Admitted::from_slot(body));
                Ok(Stop::Exchange(0))
            }
            entry @ (Entry::Reserved | Entry::Deferred(_) | Entry::Responding(_)) => {
                *entry = Entry::Stopped;
                Ok(Stop::Exchange(0))
            }
            Entry::Duplex(state) => {
                let state = unsafe { withdraw(place, state) };
                Ok(Stop::Exchange(state.input.into_buffer().discard()))
            }
            Entry::Pending(body) => unsafe {
                buffers::try_discard(withdraw(place, body), ledger, proof, self.origin)
            }.map(|()| Stop::Exchange(0)),
            Entry::Building(body) => {
                let loan = unsafe { ledger.bind_mut(body) };
                unsafe { stop(place) };
                let loan = unsafe { loan.into_slot() };
                A::release(loan).try_abandon(ledger, proof)
                    .map(|()| Stop::Exchange(0)).map_err(requests::Error::from)
            }
        };
        selected.stop();
        result
    }


}

impl<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode, O: credit::Origin> Credit<'a, 'd, A, M, O> {
    pub(in crate::manifold::requests) fn push<E: credit::Evidence>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut proof: E,
        input: Shape<resident::Shared<'d>>,
        boundary: Boundary,
        request: credit::Limits,
        conn: credit::Limits,
    ) -> Push<A::PushError> {
        let mut selected = self.live.entry;
        let place = ptr::from_mut(&mut selected.get_mut().entry);
        match unsafe { &mut *place } {
            Entry::Pending(body) => {
                match unsafe {
                    buffers::try_push(body, ledger, proof, input, request, conn)
                } {
                    Ok(()) => Push::Consumed,
                    Err(error) => Push::Failed(InputError::Request(error)),
                }
            }
            Entry::Building(body) => {
                let result = {
                    let mut loan = unsafe { ledger.bind_mut(&mut *body) };
                    match A::try_push(
                        &mut loan, ledger, &mut proof, input, request, conn,
                    ) {
                        stream::Push::Accepted => Ok(()),
                        stream::Push::Discarded(input) => {
                            let result = match boundary {
                                Boundary::More => Ok(()),
                                Boundary::End => A::try_end(body),
                            };
                            drop(proof);
                            drop(input);
                            return match result {
                                Ok(()) => { selected.ready(); Push::Building }
                                Err(error) => Push::Failed(InputError::Request(Error::Body(error))),
                            };
                        }
                        stream::Push::Refused { input, error } => {
                            drop(proof);
                            drop(input);
                            return Push::Failed(InputError::Request(Error::Body(error)));
                        }
                        stream::Push::Failed(error) =>
                            Err(InputError::Request(Error::Body(error))),
                        stream::Push::Rejected(error) => Err(InputError::Build(error)),
                    }
                };
                let result = match result {
                    Ok(()) if matches!(boundary, Boundary::End) =>
                        A::try_end(body).map_err(|error| InputError::Request(Error::Body(error))),
                    result => result,
                };
                drop(proof);
                match result {
                    Ok(()) => { selected.ready(); Push::Building }
                    Err(error) => Push::Failed(error),
                }
            }
            Entry::Duplex(state) => match state.input.push(input, boundary) {
                Ok(()) => {
                    selected.wake_if_idle();
                    Push::Queued
                }
                Err(rejected) => {
                    let (input, error) = match rejected {
                        PushError::Finished(input) =>
                            (input, Error::Body(body::Error::InputFinished)),
                        PushError::Buffer(rejected) => rejected.into_parts(),
                        PushError::Finish { input, error } => (input, Error::Duplex(error)),
                    };
                    drop(input);
                    Push::Failed(InputError::Request(error))
                }
            },
            Entry::Responding(_) | Entry::Response(_) | Entry::Closing(_) => Push::Consumed,
            entry => Push::Inactive { phase: entry.phase() },
        }
    }
}
