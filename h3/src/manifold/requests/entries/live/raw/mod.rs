use crate::manifold::server::{self, InputWork};
use core::marker::PhantomData;
use dope::core::driver::schedule::ready;
use dope_quic::conn::id;
use o3::buffer::segments::source::Sequence;
use o3::mem::slot;
use std::{mem::MaybeUninit, num::NonZero, ops::ControlFlow, pin::Pin, ptr};

use sark_core::{
    body::{self, credit},
    decode::incoming::Incoming as _,
    duplex::input::PushError,
    manifold::stream::Boundary,
};

use crate::manifold::{
    encoder,
    requests::{
        self, Error,
        book::input::Push,
        duplex,
        entries::{
            self, Entry, Slot,
            live::{Input, Live},
        },
        exchange, task,
    },
};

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

pub(in crate::manifold) struct Selected<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    T,
    const ID: u8,
> {
    live: Live<'a, 'd, A, M, ID>,
    slot: *mut Slot<'d, A, M, ID>,
    field: T,
}

pub(in crate::manifold) enum Output<'d, T, M: dope_quic::stream::release::Mode> {
    Status(sark_http::payload::response::status::Code),
    Active(*mut task::Active<'d, T, M>),
    Prepared(*mut encoder::Pending<'d, M>, bool),
}

pub(in crate::manifold) type Reply<'a, 'd, A, M, const ID: u8> =
    Selected<'a, 'd, A, M, Output<'d, <A as server::Application<'d, ID>>::Task, M>, ID>;

pub(in crate::manifold) enum Ready<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> {
    Reply(Reply<'a, 'd, A, M, ID>),
    Duplex(Selected<'a, 'd, A, M, (requests::Id, *mut duplex::State<'d, A::Duplex>), ID>),
    Input(Selected<'a, 'd, A, M, (&'a mut credit::raw::Account, *mut A::Incoming), ID>),
}

impl<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    O: credit::Origin,
    const ID: u8,
> Input<'a, 'd, A, M, O, ID>
{
    pub(in crate::manifold) fn id(&self) -> requests::Id {
        // SAFETY: identity and the map key are disjoint from the input payload.
        let identity = unsafe { ptr::addr_of!((*self.slot).identity).read() };
        requests::Id::from_entry(identity, self.live.entry.key())
    }

    pub(in crate::manifold::requests) fn reserved(
        reserved: entries::Reserved<'a, 'd, A, M, ID>,
        ledger: &credit::raw::Ledger<'_, O>,
    ) -> (Self, credit::Loan<slot::Vacant<'a, A::Incoming>, O>) {
        let mut live = Live {
            entry: entries::State::Idle(reserved.entry),
        };
        let slot = ptr::from_mut(live.entry.get_mut());
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        unsafe { stop(place) };
        // This private call is made once inside the Claim's fresh Account scope.
        // Reserved admits the entire enum payload without an initialized owner.
        let payload = unsafe {
            ptr::addr_of_mut!((*place.cast::<Payload<MaybeUninit<A::Incoming>>>()).value)
        };
        let input = unsafe { ledger.bind_mut(&mut *payload) }.into_vacant();
        (
            Self {
                live,
                slot,
                origin: PhantomData,
            },
            input,
        )
    }

    pub fn target(&self, connection: id::Handle<id::Driver<'d>, ID>) -> server::Handle<'d, ID> {
        server::Handle::from_request(connection, self.id())
    }

    pub fn method(&self) -> sark_http::payload::response::Method {
        // SAFETY: method is independent of the one outstanding input payload loan.
        unsafe { ptr::addr_of!((*self.slot).method).read() }
    }

    pub fn response_ready<D: server::deadline::state::State<'d>>(
        &self,
        deadline: &mut D,
        now: dope::core::driver::schedule::clock::Moment<'d>,
    ) -> Result<(), crate::frame::ErrorCode> {
        D::transition(
            deadline,
            self.id(),
            sark_core::deadline::timeline::Transition::ResponseReady,
            now,
        )
        .map_err(server::deadline::code)
    }

    pub fn wait(
        self,
        input: credit::Loan<slot::Occupied<'a, A::Incoming>, O>,
        work: InputWork,
    ) -> Option<requests::Id> {
        let id = self.id();
        drop(input.into_uninit());
        // SAFETY: the private constructor issues one input loan and this root
        // under one fresh account identity. This is that initialized payload.
        unsafe {
            ptr::addr_of_mut!((*self.slot).entry)
                .cast::<Entry>()
                .write(Entry::Incoming(()))
        };
        match work {
            InputWork::NeedInput => {
                self.live.entry.idle();
                Some(id)
            }
            InputWork::PollRequired => {
                self.live.entry.ready().rotate();
                None
            }
        }
    }

    pub fn active<'scope, L, D, B, const RECONCILE: bool>(
        self,
        input: credit::Loan<slot::Vacant<'a, A::Incoming>, O>,
        task: A::Task,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID, RECONCILE>,
    ) where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let id = self.id();
        drop(input);
        let mut selected = self.live.entry;
        selected.get_mut().entry = Entry::Active(task::Active {
            task,
            pending: task::Pending::Future,
        });
        selected.idle();
        native.started(id);
    }

    pub fn rejected<'scope, L, D, B, const RECONCILE: bool>(
        self,
        input: credit::Loan<slot::Vacant<'a, A::Incoming>, O>,
        error: sark_core::manifold::task::Error<A::Admission>,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID, RECONCILE>,
    ) where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let id = self.id();
        drop(input);
        let retained = !self.live.entry.get().finished;
        self.live.entry.stop();
        native.task_rejected::<A>(id, retained, error);
    }

    pub fn install(
        self,
        input: credit::Loan<slot::Vacant<'a, A::Incoming>, O>,
        initial: encoder::Initial<M, ()>,
        reply: crate::conn::io::replies::Pending<'d>,
    ) {
        self.install_with::<false>(input, initial, reply);
    }

    fn install_with<const CLOSING: bool>(
        self,
        input: credit::Loan<slot::Vacant<'a, A::Incoming>, O>,
        initial: encoder::Initial<M, ()>,
        reply: crate::conn::io::replies::Pending<'d>,
    ) {
        drop(input);
        // SAFETY: consuming the same origin's vacancy ends the input field
        // custody before this root's response payload is initialized.
        let place = unsafe { ptr::addr_of_mut!((*self.slot).entry) };
        let target = unsafe { vacant(place.cast::<u8>()) };
        drop(initial.install(reply, target).into_uninit());
        let tag = if CLOSING {
            Entry::Closing(())
        } else {
            Entry::Response(())
        };
        unsafe { place.cast::<Entry>().write(tag) };
        self.live.entry.ready();
    }

    pub fn discard(self, input: credit::Loan<slot::Vacant<'a, A::Incoming>, O>) {
        drop(input);
        self.live.entry.remove();
    }

    pub fn stop(self, input: credit::Loan<slot::Vacant<'a, A::Incoming>, O>) {
        drop(input);
        self.live.entry.stop();
    }

    pub fn received(
        self,
        input: credit::Loan<slot::Occupied<'a, A::Incoming>, O>,
        work: InputWork,
    ) -> InputWork {
        drop(input.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*self.slot).entry)
                .cast::<Entry>()
                .write(Entry::Incoming(()))
        };
        if matches!(work, InputWork::PollRequired) {
            self.live.entry.ready();
        }
        work
    }

    pub fn reserve(self, input: credit::Loan<slot::Vacant<'a, A::Incoming>, O>) {
        drop(input);
        let mut entry = self.live.entry.idle();
        entry.owner.entry.get_mut().entry = Entry::Reserved;
    }

    pub fn status<'scope, L, D, B, const RECONCILE: bool>(
        self,
        input: credit::Loan<slot::Vacant<'a, A::Incoming>, O>,
        code: sark_http::payload::response::status::Code,
        native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID, RECONCILE>,
    ) -> server::Outcome
    where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let id = self.id();
        drop(input);
        let mut selected = self.live.entry;
        selected.get_mut().entry = Entry::Responding(code);
        selected.ready();
        match D::transition(
            native.deadline,
            id,
            sark_core::deadline::timeline::Transition::ResponseReady,
            native.now,
        ) {
            Ok(()) => server::Outcome::Done,
            Err(error) => server::Outcome::Close(server::deadline::code(error)),
        }
    }

    pub fn head_response<'scope, L, D, B, const RECONCILE: bool>(
        self,
        input: credit::Loan<slot::Vacant<'a, A::Incoming>, O>,
        initial: encoder::Initial<M, ()>,
        response: Result<
            crate::conn::io::replies::Pending<'d>,
            Result<crate::frame::ErrorCode, crate::conn::Error>,
        >,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID, RECONCILE>,
    ) -> server::Outcome
    where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        match response {
            Ok(reply) => {
                self.install(input, initial, reply);
                server::Outcome::Done
            }
            Err(error) => {
                let id = self.id();
                self.reserve(input);
                server::Outcome::Reject(native.response_error(id, error))
            }
        }
    }

    pub fn guarded_response<'scope, L, D, B, const RECONCILE: bool>(
        self,
        input: credit::Loan<slot::Vacant<'a, A::Incoming>, O>,
        initial: encoder::Initial<M, ()>,
        response: Result<
            crate::conn::io::replies::Pending<'d>,
            Result<crate::frame::ErrorCode, crate::conn::Error>,
        >,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID, RECONCILE>,
    ) -> server::Outcome
    where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let id = self.id();
        let reply = match response {
            Ok(reply) => reply,
            Err(error) => {
                self.reserve(input);
                return server::Outcome::Reject(native.response_error(id, error));
            }
        };
        if let Err(code) = self.response_ready(native.deadline, native.now) {
            native.h3.h3_mut().reply().discard_initial(id.target());
            drop(reply);
            self.reserve(input);
            return server::Outcome::Close(code);
        }
        self.install_with::<true>(input, initial, reply);
        server::Outcome::Done
    }

    pub fn duplex<'scope, L, D, B, const RECONCILE: bool>(
        self,
        input: credit::Loan<slot::Vacant<'a, A::Incoming>, O>,
        session: A::Duplex,
        boundary: Boundary,
        native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID, RECONCILE>,
        segments: &o3::buffer::segments::source::ContiguousPool<'d>,
    ) -> server::Outcome
    where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let buffer = match segments.try_partition() {
            Ok(buffer) => buffer,
            Err(error) => {
                drop(session);
                self.reserve(input);
                let error = requests::Error::Segments(o3::buffer::segments::Error::Retain(error));
                native.life.diagnostic(&error);
                return server::Outcome::Reject(server::request_error_code(error));
            }
        };
        let mut state = duplex::input::Input::open(session, duplex::input::Buf::new(buffer));
        let finished = match boundary {
            Boundary::More => Ok(()),
            Boundary::End => state.finish(),
        };
        drop(input);
        let mut selected = self.live.entry;
        selected.get_mut().entry = Entry::Duplex(duplex::State {
            input: state,
            response: duplex::Response::Pending,
        });
        selected.ready();
        match finished {
            Ok(()) => server::Outcome::Done,
            Err(error) => {
                let error = requests::Error::Duplex(error);
                native.life.diagnostic(&error);
                server::Outcome::Reject(server::request_error_code(error))
            }
        }
    }

    pub fn inactive<'scope, L, D, B, const RECONCILE: bool>(
        self,
        input: credit::Loan<slot::Occupied<'a, A::Incoming>, O>,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID, RECONCILE>,
    ) where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        drop(input.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*self.slot).entry)
                .cast::<Entry>()
                .write(Entry::Incoming(()))
        };
        native.close(crate::frame::ErrorCode::Internal);
    }

    pub fn step_failed<'scope, E: std::fmt::Debug, L, D, B, const RECONCILE: bool>(
        self,
        input: credit::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID, RECONCILE>,
        error: E,
        code: crate::frame::ErrorCode,
    ) where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let id = self.id();
        let flow = sark_core::life::exchange::Id::new(native.handle, id.stream_id());
        let released = match <A::Incoming>::release(input) {
            Some(release) => release.try_abandon(ledger, native.life.body(flow)),
            None => Ok(()),
        };
        let selected = self.live.entry.idle();
        let code = match released {
            Ok(()) => {
                native.life.diagnostic(&error);
                drop(error);
                code
            }
            Err(release) => {
                native
                    .life
                    .diagnostic(&(error, body::Error::Credit(release)));
                crate::frame::ErrorCode::Internal
            }
        };
        if let Some(resident) = native.reject_input(id, code) {
            selected.owner.entry.discard();
            native.rejected(id, resident, code);
        }
    }

    pub fn push_failed<'scope, E, L, D, B, const RECONCILE: bool>(
        self,
        input: credit::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID, RECONCILE>,
        error: E,
        code: crate::frame::ErrorCode,
    ) where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let id = self.id();
        drop(error);
        let Some(resident) = native.reject_input(id, code) else {
            drop(input.into_uninit());
            unsafe {
                ptr::addr_of_mut!((*self.slot).entry)
                    .cast::<Entry>()
                    .write(Entry::Incoming(()))
            };
            return;
        };
        let flow = sark_core::life::exchange::Id::new(native.handle, id.stream_id());
        let result = match <A::Incoming>::release(input) {
            Some(release) => release.try_abandon(ledger, native.life.body(flow)),
            None => Ok(()),
        };
        self.live.entry.remove();
        match result {
            Ok(()) => native.rejected(id, resident, code),
            Err(error) => native.close(server::request_error_code(error.into())),
        }
    }

    pub fn finish_failed<'scope, L, D, B, const RECONCILE: bool>(
        self,
        input: credit::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID, RECONCILE>,
        error: body::Error,
    ) where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let id = self.id();
        let flow = sark_core::life::exchange::Id::new(native.handle, id.stream_id());
        let released = match <A::Incoming>::release(input) {
            Some(release) => release.try_abandon(ledger, native.life.body(flow)),
            None => Ok(()),
        };
        let selected = self.live.entry.idle();
        if let Err(release) = released {
            native.life.diagnostic(&error);
            native.life.diagnostic(&release);
            native.close(crate::frame::ErrorCode::Internal);
            return;
        }
        let code = server::body_error_code(&error);
        if let Some(resident) = native.reject_input(id, code) {
            selected.owner.entry.discard();
            native.rejected(id, resident, code);
        }
    }

    pub fn response<'scope, L, D, B, const RECONCILE: bool>(
        self,
        input: credit::Loan<slot::Vacant<'a, A::Incoming>, O>,
        initial: encoder::Initial<M, ()>,
        response: Result<
            crate::conn::io::replies::Pending<'d>,
            Result<crate::frame::ErrorCode, crate::conn::Error>,
        >,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID, RECONCILE>,
    ) where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        match response {
            Ok(reply) => self.install(input, initial, reply),
            Err(error) => {
                let id = self.id();
                self.discard(input);
                let code = native.response_error(id, error);
                crate::manifold::owners::Projection::new(native.life, native.handle).reset(
                    native.conn,
                    id.target(),
                    code,
                );
                native.retired(id, false);
            }
        }
    }
}

impl<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> Live<'a, 'd, A, M, ID>
{
    pub(in crate::manifold::requests) fn select(
        mut self,
        account: &'a mut credit::raw::Account,
    ) -> Result<Option<Ready<'a, 'd, A, M, ID>>, requests::Error> {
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
            Entry::Incoming(input) => {
                let field = (account, ptr::from_mut(input));
                return Ok(Some(Ready::Input(Selected {
                    live: self,
                    slot,
                    field,
                })));
            }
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
pub(in crate::manifold) unsafe fn stop<I, C, D, T, R>(entry: *mut Entry<I, C, D, T, R>) {
    unsafe { entry.cast::<Entry>().write(Entry::Stopped) };
}

pub(in crate::manifold::requests) unsafe fn take_slot<'a, I, C, D, T, R, V>(
    entry: *mut Entry<I, C, D, T, R>,
    value: &'a mut V,
) -> slot::Occupied<'a, V> {
    let value = ptr::from_mut(value).cast::<MaybeUninit<V>>();
    unsafe {
        stop(entry);
        slot::Vacant::new(&mut *value).assume_init()
    }
}

// SAFETY: the caller owns the resident map loan. The field is the sole payload
// of the matched variant and neither pointer has been invalidated since selection.
unsafe fn withdraw<I, C, D, T, R, V>(entry: *mut Entry<I, C, D, T, R>, field: *mut V) -> V {
    let owned = unsafe { field.read() };
    unsafe { entry.write(Entry::Stopped) };
    owned
}

impl<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> Reply<'a, 'd, A, M, ID>
{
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
    ) where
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
                let pending =
                    unsafe { ptr::addr_of_mut!((*active).pending).cast::<task::Pending>() };
                server::task::cancel_task::<A, _, _, ID>(
                    task,
                    unsafe { pending.read() },
                    app,
                    life,
                    flow,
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

impl<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> Selected<'a, 'd, A, M, (requests::Id, *mut duplex::State<'d, A::Duplex>), ID>
{
    pub(in crate::manifold) fn duplex(&mut self) -> duplex::work::Work<'_, 'd, A::Duplex> {
        let (id, field) = self.field;
        // SAFETY: live owns the fixed map slot. Neither it nor any queue root
        // is accessed while the selected duplex fields are borrowed.
        let state = unsafe { &mut *field };
        duplex::work::Work::new(id, &mut state.input, &mut state.response)
    }

    pub(in crate::manifold) fn complete_duplex<R>(self, next: duplex::Next<R>) -> R {
        let mut slot = self.live.entry;
        match next {
            duplex::Next::Idle(out) => {
                slot.idle();
                out
            }
            duplex::Next::Ready(out) => {
                slot.ready().rotate();
                out
            }
            duplex::Next::Blocked(out) => {
                slot.block();
                out
            }
            duplex::Next::Finished(out) => {
                slot.get_mut().entry = Entry::Stopped;
                slot.remove();
                out
            }
        }
    }
}

impl<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> Selected<'a, 'd, A, M, (&'a mut credit::raw::Account, *mut A::Incoming), ID>
{
    pub(in crate::manifold) fn drive<'scope, L, D, B, const RECONCILE: bool>(
        self,
        router: Pin<&mut A>,
        native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID, RECONCILE>,
        budget: NonZero<usize>,
        parent: ready::Target<'d>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        A: 'a,
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let Self {
            live,
            slot,
            field: (account, field),
        } = self;
        account.scope(|mut ledger| {
            // One selected slot and its account issue exactly one native root and input loan.
            let input = unsafe { ledger.bind_mut(&mut *field) };
            unsafe { stop(ptr::addr_of_mut!((*slot).entry)) };
            let input = unsafe { input.into_slot() };
            let root = Input {
                live,
                slot,
                origin: PhantomData,
            };
            A::poll_incoming(router, root, input, &mut ledger, native, budget, parent)
        })
    }
}

/// A selected request slot retaining its exact issuing account identity.
pub(in crate::manifold::requests) struct Credit<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    O: credit::Origin,
    const ID: u8,
> {
    live: Live<'a, 'd, A, M, ID>,
    invariant: PhantomData<fn(O) -> O>,
}

// SAFETY: rebinding retains the same exclusive request slot, queue roots and
// owners; the carrier supplies the exact account origin retained by Credit.
unsafe impl<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> credit::raw::Bind for Live<'a, 'd, A, M, ID>
{
    type Origin = credit::raw::Stored;
    type Bound<O: credit::Origin> = Credit<'a, 'd, A, M, O, ID>;

    unsafe fn bind<O: credit::Origin>(self, _: O) -> Self::Bound<O> {
        Credit {
            live: self,
            invariant: PhantomData,
        }
    }
}

impl<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    O: credit::Origin,
    const ID: u8,
> Credit<'a, 'd, A, M, O, ID>
{
    pub(in crate::manifold::requests) fn reset<E: credit::Evidence>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        proof: E,
    ) -> Result<exchange::Reset, requests::Error> {
        use exchange::Reset;
        let mut selected = self.live.entry;
        let place = ptr::from_mut(&mut selected.get_mut().entry);
        let result = match unsafe { &mut *place } {
            Entry::Incoming(input) => {
                let loan = unsafe { ledger.bind_mut(input) };
                unsafe { stop(place) };
                let loan = unsafe { loan.into_slot() };
                let released = match <A::Incoming>::release(loan) {
                    Some(release) => release.try_abandon(ledger, proof),
                    None => Ok(()),
                };
                released
                    .map(|()| Reset::Cancelled)
                    .map_err(requests::Error::from)
            }
            entry @ (Entry::Reserved | Entry::Responding(_) | Entry::Duplex(_)) => {
                *entry = Entry::Stopped;
                Ok(Reset::Cancelled)
            }
            Entry::Stopped => Ok(Reset::Missing),
            Entry::Active(_) | Entry::Response(_) | Entry::Closing(_) => return Ok(Reset::Missing),
        };
        selected.remove();
        result
    }

    pub(in crate::manifold::requests) fn try_finish<'scope, L, D, B, const RECONCILE: bool>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        app: &A,
        native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID, RECONCILE>,
    ) -> Result<exchange::Termination, requests::Error>
    where
        A: 'a,
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        use exchange::Termination;
        let mut selected = self.live.entry;
        let slot = ptr::from_mut(selected.get_mut());
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        match unsafe { &mut *place } {
            Entry::Reserved => {
                selected.remove();
                Ok(Termination::Cancelled)
            }
            Entry::Stopped => {
                selected.remove();
                Ok(Termination::Removed)
            }
            Entry::Active(_) | Entry::Response(_) | Entry::Closing(_) => Ok(Termination::Retained),
            Entry::Responding(_) => Ok(Termination::InputFinished),
            Entry::Incoming(input) => {
                // This issuing account and selected root grant one exclusive input loan.
                let input = unsafe { ledger.bind_mut(input) };
                unsafe { stop(place) };
                let input = unsafe { input.into_slot() };
                let root = Input {
                    live: Live { entry: selected },
                    slot,
                    origin: PhantomData,
                };
                A::finish_incoming(app, root, input, ledger, native);
                Ok(Termination::InputFinished)
            }
            Entry::Duplex(state) => {
                state.input.finish().map_err(requests::Error::from)?;
                selected.wake_if_idle();
                Ok(Termination::InputFinished)
            }
        }
    }

    pub(in crate::manifold::requests) fn stop<E: credit::Evidence>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        proof: E,
    ) -> Result<exchange::Stop<Reply<'a, 'd, A, M, ID>>, requests::Error> {
        use exchange::Stop;
        let mut selected = self.live.entry;
        let slot = ptr::from_mut(selected.get_mut());
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        let result = match unsafe { &mut *place } {
            Entry::Stopped => return Ok(Stop::Ignored),
            Entry::Active(active) => {
                let field = Output::Active(ptr::from_mut(active));
                return Ok(Stop::Task(Selected {
                    live: Live { entry: selected },
                    slot,
                    field,
                }));
            }
            Entry::Response(response) => {
                let field = Output::Prepared(ptr::from_mut(response), false);
                return Ok(Stop::Task(Selected {
                    live: Live { entry: selected },
                    slot,
                    field,
                }));
            }
            Entry::Closing(response) => {
                let field = Output::Prepared(ptr::from_mut(response), true);
                return Ok(Stop::Task(Selected {
                    live: Live { entry: selected },
                    slot,
                    field,
                }));
            }
            entry @ (Entry::Reserved | Entry::Responding(_)) => {
                *entry = Entry::Stopped;
                Ok(Stop::Exchange(0))
            }
            Entry::Duplex(state) => {
                let state = unsafe { withdraw(place, state) };
                Ok(Stop::Exchange(state.input.into_buffer().discard()))
            }
            Entry::Incoming(input) => {
                let loan = unsafe { ledger.bind_mut(input) };
                unsafe { stop(place) };
                let loan = unsafe { loan.into_slot() };
                let released = match <A::Incoming>::release(loan) {
                    Some(release) => release.try_abandon(ledger, proof),
                    None => Ok(()),
                };
                released
                    .map(|()| Stop::Exchange(0))
                    .map_err(requests::Error::from)
            }
        };
        selected.stop();
        result
    }
}

impl<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    O: credit::Origin,
    const ID: u8,
> Credit<'a, 'd, A, M, O, ID>
{
    pub(in crate::manifold::requests) fn push<'scope, L, D, B, const RECONCILE: bool>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID, RECONCILE>,
        input: Sequence<'d>,
        boundary: Boundary,
        request: credit::Limits,
        connection: credit::Limits,
    ) -> Push
    where
        A: 'a,
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let mut selected = self.live.entry;
        let slot = ptr::from_mut(selected.get_mut());
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        match unsafe { &mut *place } {
            Entry::Incoming(receiver) => {
                let receiver = unsafe { ledger.bind_mut(receiver) };
                unsafe { stop(place) };
                let receiver = unsafe { receiver.into_slot() };
                let root = Input {
                    live: Live { entry: selected },
                    slot,
                    origin: PhantomData,
                };
                match A::push_incoming(
                    root,
                    receiver,
                    ledger,
                    native,
                    input.into(),
                    boundary,
                    request,
                    connection,
                ) {
                    Some(InputWork::NeedInput) => Push::Consumed,
                    Some(InputWork::PollRequired) => Push::Building,
                    None => Push::Handled,
                }
            }
            Entry::Duplex(state) => match state.input.push(input, boundary) {
                Ok(()) => {
                    selected.wake_if_idle();
                    Push::Queued
                }
                Err(rejected) => {
                    let (input, error) = match rejected {
                        PushError::Finished(input) => {
                            (input, Error::Body(body::Error::InputFinished))
                        }
                        PushError::Buffer(rejected) => rejected.into_parts(),
                        PushError::Finish { input, error } => (input, Error::Duplex(error)),
                    };
                    drop(input);
                    Push::Failed(error)
                }
            },
            Entry::Responding(_) | Entry::Response(_) | Entry::Closing(_) => Push::Consumed,
            entry => Push::Inactive {
                phase: entry.phase(),
            },
        }
    }
}
