type RequestHead<Q> =
    <<Q as sark_core::route::Schema>::Head as sark_core::request::raw::Projection<Q>>::Data<
        section::storage::Bytes,
    >;

type ParsedHead<Q> = sark_core::request::raw::Parsed<
    sark_core::request::Head<section::storage::Bytes, <Q as sark_core::route::Schema>::Frame>,
    Q,
>;
type ReceivingFor<'d, C, Phase> = body::Body<'d, C, Infallible, Infallible, Phase>;
type TaskProduct<'d, Tag, Q, Phase> = Buffered<
    Tag,
    <Q as sark_core::route::Own<'d, Infallible, Infallible>>::Fields,
    ReceivingFor<'d, <Q as sark_core::route::Own<'d, Infallible, Infallible>>::Codec, Phase>,
    sark_http::request::Id<'d>,
>;

use crate::{
    conn::{
        self, event,
        machine::{self, Connection, streams},
    },
    frame::numbers,
    server::{
        self, Target, payload, state,
        task::{response, *},
    },
    stream,
};
use core::{convert::Infallible, ops::ControlFlow};
use dope::core::{
    driver::{
        route::Identity,
        schedule::{ready, ready::task::owner},
    },
    executor::task::{
        context::wake,
        storage::{fixed::schedule as fixed, scope},
    },
};
use dope::manifold::network::listener::conn::Id;
use o3::{
    buffer::{resident, storage::Shared},
    mem::slot,
};
use sark_core::{
    body::{self, credit},
    decode::incoming::raw::Buffered,
    life::{self, owners},
    manifold::{
        schedule,
        stream::Boundary,
        task::{Body, response::StreamSlot},
    },
};
use sark_http::{
    field::metadata::section::{self, rules},
    owner::cause,
};
use std::{
    mem::offset_of,
    pin::{self, Pin},
    ptr::NonNull,
};

type Scope<'slot, 'brand, 'd, F, ID> =
    scope::Scope<'brand, Pin<&'slot mut fixed::Storage<'d, F, ID, Target<'d, ID>>>>;

/// These are the original storage and quota loans for a response's optional Stream.
/// No reservation exists until Response::consume supplies Some(stream).
pub struct Streams<'slot, 'brand, 'd, F, ID: Identity + 'd, Case, const N: usize> {
    pub scope: Scope<'slot, 'brand, 'd, F, ID>,
    pub table: &'slot mut registry::Table,
    pub index: &'slot mut registry::Index<fixed::Id<'brand, 'd, ID>>,
    pub quota: [&'slot mut u32; N],
    pub connection: Id<'d, ID>,
    pub key: stream::Key,
    pub parent: wake::RootWaker<'d>,
    pub tag: Case,
}

impl<'slot, 'brand, 'd, F, ID, Case, S, const N: usize> StreamSlot<S>
    for Streams<'slot, 'brand, 'd, F, ID, Case, N>
where
    ID: Identity + 'd,
    Case: fixed::selected::Variant<F, Value = Body<Case, S>>,
{
    type Owner = Result<
        Option<(
            fixed::Entry<'slot, 'd, F, Target<'d, ID>, Target<'d, ID>, Case>,
            registry::Entry<'slot, fixed::Id<'brand, 'd, ID>>,
            [&'slot mut u32; N],
        )>,
        numbers::ErrorCode,
    >;

    fn insert(self, source: Option<S>) -> Self::Owner {
        const {
            assert!(N <= 1);
        }
        let Some(source) = source else {
            return Ok(None);
        };
        let registered = match self.table.vacant(self.index, self.key) {
            Ok(registered) => registered,
            Err(error) => {
                drop(source);
                return Err(error.code());
            }
        };
        let mut quota = self.quota;
        if quota.first().is_some_and(|remaining| **remaining == 0) {
            drop(source);
            drop(registered);
            return Err(numbers::ErrorCode::RefusedStream);
        }
        let admission = match self
            .scope
            .into_admission(owner::Owner::from(self.connection), self.parent)
        {
            Ok(admission) => admission,
            Err(error) => {
                drop(source);
                drop(registered);
                return Err(reject_code(
                    sark_core::manifold::task::Error::Admission(error).rejection(),
                ));
            }
        };
        let target = registered.target();
        let (id, state) = admission.install::<Case>(
            Body {
                tag: self.tag,
                held: true,
                stream: source,
            },
            target,
        );
        for remaining in &mut quota {
            **remaining -= 1;
        }
        let registered = registered.insert(id);
        // The same pinned stream stays parked until its initial Head/Pending output
        // is committed and returned. Existing resume then clears held and wakes it.
        let state = state.idle();
        Ok(Some((state, registered, quota)))
    }
}
/// # Safety
/// The native Head and Body layouts match this original row's selected variants.
pub unsafe trait OutputLayout<'d> {
    type HeadTag: Copy;
    type BodyTag: Copy;
    type BodyState;
    fn state(value: &Self::BodyState) -> sark_core::manifold::task::response::State;
    const HEAD: Self::HeadTag;
    const BODY: Self::BodyTag;
}

pub trait Diagnostics<C: Copy, M, E: event::Evidence, const TASK: bool> {
    type Retained;
    fn before(
        &mut self,
        mode: &mut M,
        call: life::exchange::Id<C, stream::Key>,
        error: &conn::Error,
    );
    fn after(
        &mut self,
        call: life::exchange::Id<C, stream::Key>,
        error: conn::Error,
    ) -> Self::Retained;
    fn retired(&mut self, mode: &mut M, owner: C, value: Option<E::Retired>);
}

impl<C, M, P> Diagnostics<C, M, event::Retirement, true> for P
where
    C: Copy,
    M: life::Mode<C, stream::Key>,
    P: server::app::Response<C>,
{
    type Retained = conn::Error;
    fn before(
        &mut self,
        mode: &mut M,
        call: life::exchange::Id<C, stream::Key>,
        error: &conn::Error,
    ) {
        server::runtime::app::response(mode, call, error, self);
    }
    fn after(&mut self, _: life::exchange::Id<C, stream::Key>, error: conn::Error) -> conn::Error {
        error
    }
    fn retired(&mut self, mode: &mut M, owner: C, value: Option<event::Retirement>) {
        if let Some(value) = value {
            server::task::release_retired(mode, owner, value, cause::Staging::Reset);
        }
    }
}

impl<C: Copy, E: event::Evidence, P> Diagnostics<C, life::mode::Disabled, E, false> for P
where
    P: server::app::Diagnostic<Infallible, C>,
{
    type Retained = ();
    fn before(
        &mut self,
        _: &mut life::mode::Disabled,
        _: life::exchange::Id<C, stream::Key>,
        _: &conn::Error,
    ) {
    }
    fn after(&mut self, call: life::exchange::Id<C, stream::Key>, error: conn::Error) {
        self.diagnostic(call.connection(), server::app::Error::Connection(error));
    }
    fn retired(&mut self, _: &mut life::mode::Disabled, _: C, value: Option<E::Retired>) {
        drop(value);
    }
}

pub trait StreamEnd<'d, C: Copy>: Sized {
    /// # Safety
    /// key names this same registered, initialized, held Body.
    unsafe fn resume(self, key: stream::Key) -> Result<(), (Self, numbers::ErrorCode)>;
    /// # Safety
    /// call names the initialized task in this same Scope and registry.
    unsafe fn cancel<M: life::Mode<C, stream::Key>>(
        self,
        call: life::exchange::Id<C, stream::Key>,
        mode: &mut M,
    );
}

impl<'d, C: Copy> StreamEnd<'d, C> for Infallible {
    unsafe fn resume(self, _: stream::Key) -> Result<(), (Self, numbers::ErrorCode)> {
        match self {}
    }
    unsafe fn cancel<M: life::Mode<C, stream::Key>>(
        self,
        _: life::exchange::Id<C, stream::Key>,
        _: &mut M,
    ) {
        match self {}
    }
}

impl<'brand, 'd, ID, Flat> StreamEnd<'d, Id<'d, ID>>
    for (
        Pin<
            &mut scope::Scope<'brand, fixed::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>>,
        >,
        &mut Flat::Quotas,
        &mut registry::Table,
        &mut registry::Index<fixed::Id<'brand, 'd, ID>>,
    )
where
    ID: Identity + 'd,
    Flat: sark_core::manifold::task::Storage<'d> + BodyResume<'d, ID>,
{
    unsafe fn resume(mut self, key: stream::Key) -> Result<(), (Self, numbers::ErrorCode)> {
        let Some(task) = self.2.entry(self.3, key) else {
            return Err((self, numbers::ErrorCode::InternalError));
        };
        let mut entries = self.0.as_mut().scope();
        let entry: fixed::Entry<'_, 'd, Flat, Target<'d, ID>, Target<'d, ID>> = unsafe {
            o3::depot::raw::Proof::<_, o3::depot::index::Initialized<()>>::new((
                entries.as_mut(),
                task.task().position(),
            ))
        }
        .into();
        unsafe { Flat::resume(entry) };
        Ok(())
    }

    unsafe fn cancel<M: life::Mode<Id<'d, ID>, stream::Key>>(
        self,
        call: life::exchange::Id<Id<'d, ID>, stream::Key>,
        mode: &mut M,
    ) {
        if let Some(task) = self.2.take_stream(self.3, call.stream()) {
            if unsafe { cancel(self.0, self.1, task) } {
                mode.observe(life::Event::TaskCancelled(call));
            }
        }
    }
}

impl<'slot, 'reg, 'quota, 'd, ID, F, Case, S, Task, const N: usize> StreamEnd<'d, Id<'d, ID>>
    for (
        fixed::Entry<'slot, 'd, F, Target<'d, ID>, Target<'d, ID>, Case>,
        registry::Entry<'reg, Task>,
        [&'quota mut u32; N],
    )
where
    ID: Identity + 'd,
    Case: fixed::selected::Variant<F, Value = sark_core::manifold::task::Body<Case, S>>,
{
    unsafe fn resume(mut self, _: stream::Key) -> Result<(), (Self, numbers::ErrorCode)> {
        self.0.value().clear_held();
        drop(self.1);
        self.0.wake();
        Ok(())
    }

    unsafe fn cancel<M: life::Mode<Id<'d, ID>, stream::Key>>(
        self,
        call: life::exchange::Id<Id<'d, ID>, stream::Key>,
        mode: &mut M,
    ) {
        self.1.discard();
        let target = self.0.discard();
        for remaining in self.2 {
            *remaining += 1;
        }
        if target.unreported() {
            mode.observe(life::Event::TaskCancelled(call));
        }
    }
}

fn release_completed<'slot, 'reg, 'd, ID, F, Q, Task, const N: usize>(
    vacant: fixed::selected::Vacant<'slot, 'd, F, Target<'d, ID>, Q>,
    task: registry::Entry<'reg, Task>,
    quota: [&mut u32; N],
) where
    ID: Identity + 'd,
    Q: fixed::selected::Placement<'slot, 'd, Source = Target<'d, ID>>,
{
    task.discard();
    drop(vacant);
    for remaining in quota {
        *remaining += 1;
    }
}

pub trait Stored<'d, C: Copy> {
    type Stream: StreamEnd<'d, C>;
    fn into_stream(self) -> Result<Option<Self::Stream>, numbers::ErrorCode>;
}
impl<'d, C: Copy> Stored<'d, C> for () {
    type Stream = Infallible;
    fn into_stream(self) -> Result<Option<Infallible>, numbers::ErrorCode> {
        Ok(None)
    }
}
impl<'d, C: Copy, T: StreamEnd<'d, C>> Stored<'d, C> for Result<Option<T>, numbers::ErrorCode> {
    type Stream = T;
    fn into_stream(self) -> Result<Option<T>, numbers::ErrorCode> {
        self
    }
}

pub struct Output<
    'row,
    'd,
    I: OutputLayout<'d>,
    const N: usize,
    const LIVE: bool,
    const HEAD: bool,
    const TAGGED: bool,
> {
    row: core::mem::ManuallyDrop<
        o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
    >,
    lifetime: core::marker::PhantomData<&'d ()>,
}

impl<
    'row,
    'd,
    I: OutputLayout<'d>,
    const N: usize,
    const LIVE: bool,
    const HEAD: bool,
    const TAGGED: bool,
> Output<'row, 'd, I, N, LIVE, HEAD, TAGGED>
{
    pub fn key(&self) -> stream::Key {
        self.row.key()
    }

    fn into_row(
        self,
    ) -> o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, N, LIVE> {
        let mut this = core::mem::ManuallyDrop::new(self);
        unsafe { core::mem::ManuallyDrop::take(&mut this.row) }
    }

    pub fn retain(
        self,
    ) -> o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, N, true> {
        // The selected complete output remains valid; only a real wait publishes it.
        let mut row = self.into_row();
        if !TAGGED {
            unsafe {
                if HEAD {
                    row.as_mut_ptr()
                        .cast::<I::HeadTag>()
                        .as_ptr()
                        .write(I::HEAD);
                } else {
                    row.as_mut_ptr()
                        .cast::<I::BodyTag>()
                        .as_ptr()
                        .write(I::BODY);
                }
            }
        }
        unsafe { row.assume_init() }
    }
}

impl<
    'd,
    I: OutputLayout<'d>,
    const N: usize,
    const LIVE: bool,
    const HEAD: bool,
    const TAGGED: bool,
> Drop for Output<'_, 'd, I, N, LIVE, HEAD, TAGGED>
{
    fn drop(&mut self) {
        // The same exclusive vacancy retains the allocation through native payload Drop.
        let mut vacant = unsafe { core::mem::ManuallyDrop::take(&mut self.row) }.into_uninit();
        let pointer = vacant.as_mut_ptr();
        unsafe {
            if HEAD {
                server::response::raw::head_ptr::<'d, I::HeadTag, I>(pointer)
                    .as_ptr()
                    .drop_in_place();
            } else {
                let body = pointer
                    .cast::<server::response::raw::BodyLayout<'d, I::BodyTag, I::BodyState>>()
                    .as_ptr();
                core::ptr::addr_of_mut!((*body).pending).drop_in_place();
                core::ptr::addr_of_mut!((*body).state).drop_in_place();
            }
        }
        drop(vacant);
    }
}

impl<'row, 'd, I: OutputLayout<'d>, const N: usize, const LIVE: bool, const HEAD: bool>
    Output<'row, 'd, I, N, LIVE, HEAD, true>
{
    /// # Safety
    /// The selected complete Head or Body is this exact row's initialized variant.
    pub unsafe fn selected(
        row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
    ) -> Self {
        Self {
            row: core::mem::ManuallyDrop::new(row),
            lifetime: core::marker::PhantomData,
        }
    }
}

impl<'row, 'd, I: OutputLayout<'d>, const N: usize, const LIVE: bool>
    Output<'row, 'd, I, N, LIVE, true, false>
{
    /// # Safety
    /// Every previous owner and loan in this original row has ended.
    unsafe fn empty(
        mut row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
        outcome: life::Outcome,
    ) -> Self {
        let destination =
            unsafe { server::response::raw::head_ptr::<I::HeadTag, I>(row.as_mut_ptr()) };
        let target = server::response::raw::head(
            unsafe {
                slot::raw::Vacant::new(
                    &mut *destination.as_ptr().cast::<core::mem::MaybeUninit<_>>(),
                )
            },
            sark_core::manifold::task::response::State::Complete(outcome),
            server::response::Count::Pending,
        );
        drop(target.into_uninit());
        unsafe { Self::initialized(row) }
    }

    /// # Safety
    /// The final native Head is initialized; all prior input fields and loans ended.
    pub unsafe fn initialized(
        row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
    ) -> Self {
        const {
            assert!(
                size_of::<I>() >= size_of::<server::response::raw::HeadLayout<'d, I::HeadTag>>()
            );
            assert!(
                align_of::<I>() >= align_of::<server::response::raw::HeadLayout<'d, I::HeadTag>>()
            );
        }
        Self {
            row: core::mem::ManuallyDrop::new(row),
            lifetime: core::marker::PhantomData,
        }
    }
}

impl<'row, 'd, I: OutputLayout<'d>, const N: usize, const LIVE: bool, const TAGGED: bool>
    Output<'row, 'd, I, N, LIVE, true, TAGGED>
{
    fn head(&mut self) -> &mut server::response::Head<'d> {
        unsafe {
            &mut (*self
                .row
                .as_mut_ptr()
                .cast::<server::response::raw::HeadLayout<'d, I::HeadTag>>()
                .as_ptr())
            .head
        }
    }

    fn into_body(self) -> Output<'row, 'd, I, N, LIVE, false, false> {
        use server::response::raw::{BodyLayout, HeadLayout};
        const {
            assert!(!core::mem::needs_drop::<
                sark_core::manifold::task::response::State,
            >());
            assert!(
                size_of::<HeadLayout<'d, I::HeadTag>>()
                    >= size_of::<BodyLayout<'d, I::BodyTag, I::BodyState>>()
            );
            assert!(
                align_of::<HeadLayout<'d, I::HeadTag>>()
                    >= align_of::<BodyLayout<'d, I::BodyTag, I::BodyState>>()
            );
            assert!(size_of::<I::HeadTag>() == size_of::<I::BodyTag>());
            assert!(align_of::<I::HeadTag>() == align_of::<I::BodyTag>());
            assert!(
                offset_of!(HeadLayout<'d, I::HeadTag>, head)
                    + offset_of!(server::response::Head<'d>, pending)
                    == offset_of!(BodyLayout<'d, I::BodyTag, I::BodyState>, pending)
            );
            assert!(
                offset_of!(HeadLayout<'d, I::HeadTag>, head)
                    + offset_of!(server::response::Head<'d>, state)
                    == offset_of!(BodyLayout<'d, I::BodyTag, I::BodyState>, state)
            );
        }
        Output {
            row: core::mem::ManuallyDrop::new(self.into_row()),
            lifetime: core::marker::PhantomData,
        }
    }
}

impl<'row, 'd, I: OutputLayout<'d>, const N: usize, const LIVE: bool, const TAGGED: bool>
    Output<'row, 'd, I, N, LIVE, false, TAGGED>
{
    fn pending(&mut self) -> &mut server::response::Pending<'d> {
        unsafe {
            let body = self
                .row
                .as_mut_ptr()
                .cast::<server::response::raw::BodyLayout<'d, I::BodyTag, I::BodyState>>()
                .as_ptr();
            &mut *core::ptr::addr_of_mut!((*body).pending)
        }
    }

    fn state(&mut self) -> &I::BodyState {
        unsafe {
            let body = self
                .row
                .as_mut_ptr()
                .cast::<server::response::raw::BodyLayout<'d, I::BodyTag, I::BodyState>>()
                .as_ptr();
            &*core::ptr::addr_of!((*body).state)
        }
    }
}

pub(in crate::server) unsafe fn head<
    'row,
    'd,
    I,
    F,
    E,
    C: Copy,
    M,
    P,
    T,
    const N: usize,
    const LIVE: bool,
    const TAGGED: bool,
    const TASK: bool,
    const COMMIT: bool,
>(
    mut output: Output<'row, 'd, I, N, LIVE, true, TAGGED>,
    mut writer: streams::Writer<
        '_,
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    progress: Result<ControlFlow<conn::DataBlock>, conn::Error>,
    owner: C,
    end: ControlFlow<life::Outcome, T>,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    I: OutputLayout<'d>,
    F: rules::Policy,
    E: event::Evidence,
    M: state::Transitions<C>,
    P: Diagnostics<C, M, E, TASK>,
    T: StreamEnd<'d, C>,
{
    use schedule::ControlTurn;
    let call = identify(owner, output.key());
    match progress {
        Ok(ControlFlow::Break(block)) => {
            drop(writer);
            return ControlTurn::blocked(block).apply(output.retain());
        }
        Err(error) => {
            drop(output);
            if COMMIT {
                writer.discard_pending();
            }
            let code = error.code();
            report.before(mode, call, &error);
            let error = report.after(call, error);
            if let ControlFlow::Continue(task) = end {
                unsafe { task.cancel(call, mode) };
            }
            report.retired(mode, owner, writer.reset::<E>(code));
            if TASK {
                call.retire(mode, life::Outcome::Rejected);
            }
            drop(error);
            return ControlTurn::idle();
        }
        Ok(ControlFlow::Continue(())) => {}
    }
    if !output.head().pending.is_empty() {
        if TASK {
            output.head().observe(mode, call);
        }
        return unsafe {
            send::<_, _, _, _, _, _, _, N, LIVE, false, TASK>(
                output.into_body(),
                writer,
                owner,
                end,
                mode,
                report,
            )
        };
    }
    match end {
        ControlFlow::Break(outcome) => {
            let settled = matches!(output.head().count, server::response::Count::Settled);
            let finished = writer.finish();
            if TASK {
                output.head().observe(mode, call);
            }
            if let Err(error) = finished {
                drop(output);
                report.before(mode, call, &error);
                let error = report.after(call, error);
                if TASK {
                    call.retire(mode, life::Outcome::Rejected);
                }
                drop(error);
                return ControlTurn::idle();
            }
            if TASK {
                call.retire(mode, outcome);
            }
            drop(output);
            if TASK && settled {
                ControlTurn::idle()
            } else {
                ControlTurn::complete()
            }
        }
        ControlFlow::Continue(task) => {
            if TASK {
                output.head().observe(mode, call);
            }
            match unsafe { task.resume(call.stream()) } {
                Ok(()) => {
                    drop(writer);
                    drop(output);
                    ControlTurn::idle()
                }
                Err((task, code)) => {
                    drop(output);
                    unsafe { task.cancel(call, mode) };
                    report.retired(mode, owner, writer.reset::<E>(code));
                    call.retire(mode, life::Outcome::Rejected);
                    ControlTurn::idle()
                }
            }
        }
    }
}

pub(in crate::server) unsafe fn send<
    'row,
    'd,
    I,
    F,
    E,
    C: Copy,
    M,
    P,
    T,
    const N: usize,
    const LIVE: bool,
    const TAGGED: bool,
    const TASK: bool,
>(
    mut output: Output<'row, 'd, I, N, LIVE, false, TAGGED>,
    mut writer: streams::Writer<
        '_,
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    owner: C,
    end: ControlFlow<life::Outcome, T>,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    I: OutputLayout<'d>,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<C, stream::Key>,
    P: Diagnostics<C, M, E, TASK>,
    T: StreamEnd<'d, C>,
{
    use schedule::{ControlTurn, DataTurn, WorkClass};
    let call = identify(owner, output.key());
    let boundary = match &end {
        ControlFlow::Break(_) => Boundary::End,
        ControlFlow::Continue(_) => Boundary::More,
    };
    let result = writer.send_pending::<TASK, _, _>(
        output.pending(),
        boundary,
        &mut owners::Sink::new(mode, owner),
    );
    match result {
        Ok(ControlFlow::Break(block)) => {
            drop(writer);
            ControlTurn::from_step(DataTurn::Blocked(block), WorkClass::Data).apply(output.retain())
        }
        Ok(ControlFlow::Continue(_)) if !output.pending().is_empty() => {
            drop(writer);
            ControlTurn::from_step(DataTurn::Progress(WorkClass::Data), WorkClass::Data)
                .apply(output.retain())
        }
        Ok(ControlFlow::Continue(_)) => match end {
            ControlFlow::Break(outcome) => {
                let finished = writer.finish();
                drop(output);
                match finished {
                    Ok(()) => {
                        if TASK {
                            call.retire(mode, outcome);
                        }
                        ControlTurn::from_step(DataTurn::Complete, WorkClass::Data)
                    }
                    Err(error) => {
                        report.before(mode, call, &error);
                        let error = report.after(call, error);
                        if TASK {
                            call.retire(mode, life::Outcome::Rejected);
                        }
                        drop(error);
                        ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
                    }
                }
            }
            ControlFlow::Continue(task) => match unsafe { task.resume(call.stream()) } {
                Ok(()) => {
                    drop(writer);
                    drop(output);
                    ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
                }
                Err((task, code)) => {
                    drop(output);
                    unsafe { task.cancel(call, mode) };
                    report.retired(mode, owner, writer.reset::<E>(code));
                    call.retire(mode, life::Outcome::Rejected);
                    ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
                }
            },
        },
        Err(error) => {
            let code = error.code();
            report.before(mode, call, &error);
            let charge = if M::ENABLED {
                output.pending().retention()
            } else {
                o3::buffer::hold::Charge::default()
            };
            drop(output);
            if TASK && M::ENABLED {
                owners::Projection::new(mode).apply(sark_http::owner::Effect::new(
                    call,
                    charge,
                    sark_http::owner::Change::StagingReleased(cause::Staging::Reset),
                ));
            }
            let error = report.after(call, error);
            if let ControlFlow::Continue(task) = end {
                unsafe { task.cancel(call, mode) };
            }
            report.retired(mode, owner, writer.reset::<E>(code));
            if TASK {
                call.retire(mode, life::Outcome::Rejected);
            }
            drop(error);
            ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
        }
    }
}

pub(in crate::server) unsafe fn commit<
    'row,
    'connection,
    'd,
    I,
    F,
    E,
    C: Copy,
    M,
    P,
    A,
    const N: usize,
    const LIVE: bool,
    const TAGGED: bool,
    const TASK: bool,
>(
    output: Output<'row, 'd, I, N, LIVE, true, TAGGED>,
    prepared: streams::PreparedWriter<
        'connection,
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    stored: A,
    owner: C,
    outcome: life::Outcome,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    I: OutputLayout<'d>,
    F: rules::Policy,
    E: event::Evidence,
    M: state::Transitions<C>,
    P: Diagnostics<C, M, E, TASK>,
    A: Stored<'d, C>,
{
    let call = identify(owner, output.key());
    let end = match stored.into_stream() {
        Ok(Some(stream)) => {
            mode.observe(life::Event::TaskAdmitted(call));
            ControlFlow::Continue(stream)
        }
        Ok(None) => ControlFlow::Break(outcome),
        Err(code) => {
            let writer = prepared.discard();
            drop(output);
            report.retired(mode, owner, writer.reset::<E>(code));
            if TASK {
                call.retire(mode, life::Outcome::Rejected);
            }
            return schedule::ControlTurn::idle();
        }
    };
    let (writer, progress) = prepared.commit();
    let progress = progress.map(|step| step.map_break(|_| conn::DataBlock::Egress));
    unsafe {
        head::<_, _, _, _, _, _, _, N, LIVE, TAGGED, TASK, true>(
            output, writer, progress, owner, end, mode, report,
        )
    }
}

fn reported<C: Copy, M: life::Mode<C, stream::Key>, P: server::app::Response<C>>(
    owner: C,
    key: stream::Key,
    error: conn::Error,
    mode: &mut M,
    report: &mut P,
) -> numbers::ErrorCode {
    let code = error.code();
    server::runtime::app::response(mode, identify(owner, key), &error, report);
    code
}

/// # Safety
/// The original row exclusively owns the disjoint input head and body.
/// head points to its sole ManuallyDrop owner; reply is its last live borrow.
/// LOCAL is true only for Sync with an overlapping live body; other callers own the final prefix.
pub(in crate::server) unsafe fn denied<
    'row,
    'value,
    'reply,
    'd: 'reply,
    I,
    H,
    B,
    R,
    O,
    F,
    E,
    Owner: Copy,
    M,
    P,
    const N: usize,
    const LIVE: bool,
    const TASK: bool,
    const LOCAL: bool,
>(
    mut row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
    head: core::ptr::NonNull<H>,
    body: credit::raw::Loan<slot::Occupied<'value, B>, O>,
    reply: R,
    ledger: &mut credit::raw::Ledger<'_, O>,
    connection: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    owner: Owner,
    mode: &mut M,
    report: &mut P,
) -> ControlFlow<numbers::ErrorCode>
where
    I: OutputLayout<'d>,
    B: server::response::raw::Guarded,
    R: sark_http::payload::response::dispatch::Response<
            'reply,
            'd,
            (),
            Infallible,
            Kind = sark_http::payload::response::dispatch::Sync,
            Stream = sark_http::payload::response::dispatch::Never,
        >,
    O: credit::Origin,
    F: rules::Policy,
    E: event::Evidence,
    M: state::Transitions<Owner>,
    P: Diagnostics<Owner, M, E, TASK>,
{
    use sark_core::manifold::task::response::State;
    use sark_http::payload::response::dispatch::Response;
    const {
        assert!(size_of::<I>() >= size_of::<server::response::raw::HeadLayout<'d, I::HeadTag>>());
        assert!(align_of::<I>() >= align_of::<server::response::raw::HeadLayout<'d, I::HeadTag>>());
    }
    let key = row.key();
    let call = identify(owner, key);
    let final_output = row
        .as_mut_ptr()
        .cast::<server::response::raw::HeadLayout<'d, I::HeadTag>>();
    let mut temporary = core::mem::MaybeUninit::uninit();
    let destination: *mut core::mem::MaybeUninit<server::response::Head<'d>> = if LOCAL {
        &mut temporary
    } else {
        unsafe { core::ptr::addr_of_mut!((*final_output.as_ptr()).head).cast() }
    };
    let mut output = server::response::raw::head(
        unsafe { slot::raw::Vacant::new(&mut *destination) },
        State::Complete(life::Outcome::Rejected),
        if TASK {
            server::response::Count::Settled
        } else {
            server::response::Count::Pending
        },
    );
    let encoder = unsafe {
        server::response::Encoder::<_, M, (), Owner, true>::new(
            (&mut *connection, key),
            output.get_mut(),
            None,
            (),
        )
    };
    let done = <R as Response<'reply, 'd, (), Infallible>>::consume(reply, encoder);
    unsafe { head.as_ptr().drop_in_place() };
    let code = 'failed: {
        let prepared = match done {
            Ok(done) => done,
            Err(error) => {
                drop(output);
                let code = error.code();
                report.before(mode, call, &error);
                drop(report.after(call, error));
                break 'failed code;
            }
        };
        let prepared = match prepared {
            Ok((prepared, ())) => prepared,
            Err((writer, error)) => {
                drop(output);
                drop(writer);
                let code = error.code();
                report.before(mode, call, &error);
                drop(report.after(call, error));
                break 'failed code;
            }
        };
        let (mut writer, progress) = prepared.commit();
        let progress = match progress {
            Ok(progress) => progress,
            Err(error) => {
                drop(output);
                writer.discard_pending();
                drop(writer);
                let code = error.code();
                report.before(mode, call, &error);
                drop(report.after(call, error));
                break 'failed code;
            }
        };
        if let Err(error) = B::release(body, ledger, mode, call) {
            drop(output);
            if let ControlFlow::Break(_) = progress {
                writer.discard_pending();
            }
            drop(writer);
            drop(row.into_uninit());
            return ControlFlow::Break(payload::Error::Body(body::Error::Credit(error)).code());
        }
        if TASK {
            state::Transitions::ready(mode, call);
        }
        if LOCAL {
            let value = output.into_inner();
            unsafe { core::ptr::addr_of_mut!((*final_output.as_ptr()).head).write(value) };
        } else {
            drop(output.into_uninit());
        }
        let mut output = unsafe { Output::initialized(row) };
        match progress {
            ControlFlow::Break(_) => {
                drop(writer);
                let mut row = output.retain();
                row.move_to_back(o3::depot::array::Index::at::<4>());
            }
            ControlFlow::Continue(()) => {
                if TASK {
                    output.head().observe(mode, call);
                }
                if output.head().pending.is_empty() {
                    let finished = writer.finish();
                    drop(output);
                    if let Err(error) = finished {
                        let code = error.code();
                        report.before(mode, call, &error);
                        drop(report.after(call, error));
                        return ControlFlow::Break(code);
                    }
                    if TASK {
                        call.retire(mode, life::Outcome::Rejected);
                    }
                } else {
                    let body = output.into_body();
                    drop(writer);
                    let mut row = body.retain();
                    row.move_to_back(o3::depot::array::Index::at::<1>());
                }
            }
        }
        return ControlFlow::Continue(());
    };
    let released = B::release(body, ledger, mode, call);
    drop(row.into_uninit());
    ControlFlow::Break(match released {
        Ok(()) => code,
        Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
    })
}

/// # Safety
/// head points to the sole ManuallyDrop owner borrowed by reply.
/// This unretained Sync path has no allocated row or credited body.
pub(in crate::server) unsafe fn denied_unretained<
    'reply,
    'd: 'reply,
    H,
    R,
    F,
    E,
    Owner: Copy,
    M,
    P,
    const TASK: bool,
>(
    head: core::ptr::NonNull<H>,
    reply: R,
    connection: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    key: stream::Key,
    owner: Owner,
    mode: &mut M,
    report: &mut P,
) -> ControlFlow<numbers::ErrorCode>
where
    R: sark_http::payload::response::dispatch::Response<
            'reply,
            'd,
            (),
            Infallible,
            Kind = sark_http::payload::response::dispatch::Sync,
            Stream = sark_http::payload::response::dispatch::Never,
        >,
    F: rules::Policy,
    E: event::Evidence,
    M: state::Transitions<Owner>,
    P: Diagnostics<Owner, M, E, TASK>,
{
    let call = identify(owner, key);
    let mut temporary = core::mem::MaybeUninit::uninit();
    let mut output = server::response::raw::head(
        slot::raw::Vacant::new(&mut temporary),
        sark_core::manifold::task::response::State::Complete(life::Outcome::Rejected),
        server::response::Count::Pending,
    );
    let encoder = unsafe {
        server::response::Encoder::<_, M, (), Owner, true>::new(
            (&mut *connection, key),
            output.get_mut(),
            None,
            (),
        )
    };
    let done = <R as sark_http::payload::response::dispatch::Response<
        'reply,
        'd,
        (),
        Infallible,
    >>::consume(reply, encoder);
    unsafe { head.as_ptr().drop_in_place() };
    let prepared = match done {
        Ok(done) => done,
        Err(error) => {
            drop(output);
            let code = error.code();
            report.before(mode, call, &error);
            drop(report.after(call, error));
            return ControlFlow::Break(code);
        }
    };
    let prepared = match prepared {
        Ok((prepared, ())) => prepared,
        Err((writer, error)) => {
            drop(output);
            drop(writer);
            let code = error.code();
            report.before(mode, call, &error);
            drop(report.after(call, error));
            return ControlFlow::Break(code);
        }
    };
    let (mut writer, progress) = prepared.commit();
    match progress {
        Err(error) => {
            drop(output);
            writer.discard_pending();
            drop(writer);
            let code = error.code();
            report.before(mode, call, &error);
            drop(report.after(call, error));
            return ControlFlow::Break(code);
        }
        Ok(ControlFlow::Break(_)) => {
            writer.discard_pending();
            drop(writer);
            drop(output);
        }
        Ok(ControlFlow::Continue(())) => {
            if output.pending.is_empty() {
                let finished = writer.finish();
                drop(output);
                return match finished {
                    Ok(()) => ControlFlow::Continue(()),
                    Err(error) => {
                        let code = error.code();
                        report.before(mode, call, &error);
                        drop(report.after(call, error));
                        ControlFlow::Break(code)
                    }
                };
            }
            drop(server::response::raw::into_pending(output));
            drop(writer);
        }
    }
    ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm)
}

/// # Safety
/// The original row owns the selected Fixed value after task retirement.
pub unsafe fn write_fixed<'row, 'd, I, Tag: Copy, Route, V, F, C: Copy, M, P, const LIVE: bool>(
    mut row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: C,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    'd: 'row,
    I: OutputLayout<'d>,
    F: section::rules::Policy,
    V: sark_http::payload::response::dispatch::Response<
            'd,
            'd,
            Route,
            Infallible,
            Stream = sark_http::payload::response::dispatch::Never,
        >,
    M: state::Transitions<C>,
    P: server::app::Response<C>,
{
    if !connection.streams().headers().is_ready() {
        return schedule::ControlTurn::blocked(conn::DataBlock::Egress)
            .apply(unsafe { row.assume_init() });
    }
    let pointer = row
        .as_mut_ptr()
        .cast::<sark_core::manifold::task::Fixed<'d, Tag, V>>()
        .as_ptr();
    let id = unsafe { core::ptr::addr_of!((*pointer).id).read() };
    let completed = unsafe { core::ptr::addr_of!((*pointer).output).read() };
    unsafe {
        consume_fixed::<I, Route, V, F, C, M, P, LIVE>(
            row, id, completed, connection, owner, mode, report,
        )
    }
}

/// # Safety
/// The exact original row has no remaining input or previous output owner.
pub(in crate::server) unsafe fn consume_fixed<'row, 'd, I, Route, V, F, C: Copy, M, P, const LIVE: bool>(
    row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    id: sark_http::request::Id<'d>,
    value: V,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: C,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    I: OutputLayout<'d>,
    F: rules::Policy,
    V: sark_http::payload::response::dispatch::Response<
            'd,
            'd,
            Route,
            Infallible,
            Stream = sark_http::payload::response::dispatch::Never,
        >,
    M: state::Transitions<C>,
    P: server::app::Response<C>,
{
    use sark_http::payload::response::dispatch::Response;
    let key = row.key();
    let call = identify(owner, key);
    let mut output = unsafe { Output::empty(row, life::Outcome::Completed) };
    let encoder = unsafe {
        server::response::Encoder::<_, M, (), C, true>::new(
            (&mut *connection, key),
            output.head(),
            Some(id),
            (),
        )
    };
    let (prepared, ()) = match <V as Response<'d, 'd, Route, Infallible>>::consume(value, encoder) {
        Ok(Ok(parts)) => parts,
        Ok(Err((writer, error))) => {
            return unsafe {
                head::<_, _, _, _, _, _, Infallible, 9, LIVE, false, true, false>(
                    output,
                    writer,
                    Err(error),
                    owner,
                    ControlFlow::Break(life::Outcome::Completed),
                    mode,
                    report,
                )
            };
        }
        Err(error) => {
            drop(output);
            let code = error.code();
            server::runtime::app::response(mode, call, &error, report);
            reject::<_, _, _, _, true>(connection, call, code, mode);
            return schedule::ControlTurn::idle();
        }
    };
    unsafe {
        commit::<_, _, _, _, _, _, _, 9, LIVE, false, true>(
            output,
            prepared,
            (),
            owner,
            life::Outcome::Completed,
            mode,
            report,
        )
    }
}

/// # Safety
/// This exact selected row contains only the Copy Status product.
pub unsafe fn write_status<'row, 'd, I, F, E, C: Copy, M, P, const N: usize, const TASK: bool>(
    row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, N, true>,
    code: sark_http::payload::response::status::Code,
    connection: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    owner: C,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    I: OutputLayout<'d>,
    F: rules::Policy,
    E: event::Evidence,
    M: state::Transitions<C>,
    P: Diagnostics<C, M, E, TASK>,
{
    use schedule::ControlTurn;
    if !connection.streams().headers().is_ready() {
        return ControlTurn::blocked(conn::DataBlock::Egress).apply(row);
    }
    let key = row.key();
    let call = identify(owner, key);
    let writer = match streams::Writer::new(connection, key) {
        Ok(writer) => writer,
        Err(error) => {
            drop(row.into_uninit());
            let code = error.code();
            report.before(mode, call, &error);
            let error = report.after(call, error);
            reject::<_, _, _, _, TASK>(connection, call, code, mode);
            drop(error);
            return ControlTurn::idle();
        }
    };
    let prepared = match writer.prepare(sark_http::field::Response::new(code, ()), Boundary::End) {
        Ok(prepared) => prepared,
        Err((writer, error)) if error.is_pressure() => {
            drop(writer);
            return ControlTurn::blocked(conn::DataBlock::Egress).apply(row);
        }
        Err((writer, error)) => {
            drop(row.into_uninit());
            let code = error.code();
            report.before(mode, call, &error);
            let error = report.after(call, error);
            report.retired(mode, owner, writer.reset::<E>(code));
            if TASK {
                call.retire(mode, life::Outcome::Rejected);
            }
            drop(error);
            return ControlTurn::idle();
        }
    };
    let output = unsafe { Output::empty(row, life::Outcome::Rejected) };
    unsafe {
        commit::<_, _, _, _, _, _, _, N, true, false, TASK>(
            output,
            prepared,
            (),
            owner,
            life::Outcome::Rejected,
            mode,
            report,
        )
    }
}

/// # Safety
/// The selected End case is payload-free and belongs to this admitted stream.
pub unsafe fn write_end<'row, 'd, I, F, C: Copy, M, P>(
    row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, true>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: C,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    F: rules::Policy,
    M: state::Transitions<C>,
    P: server::app::Response<C>,
{
    let key = row.key();
    let call = identify(owner, key);
    let mut writer = match streams::Writer::new(connection, key) {
        Ok(writer) => writer,
        Err(error) => {
            drop(row.into_uninit());
            let code = error.code();
            server::runtime::app::response(mode, call, &error, report);
            reject::<_, _, _, _, true>(connection, call, code, mode);
            return schedule::ControlTurn::idle();
        }
    };
    match writer.send_parts(&[], &[], Boundary::End, streams::Limit::QUANTUM) {
        Ok(ControlFlow::Break(block)) => {
            drop(writer);
            schedule::ControlTurn::blocked(block).apply(row)
        }
        Ok(ControlFlow::Continue(_)) => match writer.finish() {
            Ok(()) => {
                call.retire(mode, life::Outcome::Completed);
                drop(row.into_uninit());
                schedule::ControlTurn::complete()
            }
            Err(error) => {
                drop(row.into_uninit());
                server::runtime::app::response(mode, call, &error, report);
                call.retire(mode, life::Outcome::Rejected);
                schedule::ControlTurn::idle()
            }
        },
        Err(error) => {
            drop(row.into_uninit());
            let code = error.code();
            server::runtime::app::response(mode, call, &error, report);
            if let Some(retired) = writer.reset::<event::Retirement>(code) {
                server::task::release_retired(mode, owner, retired, cause::Staging::Reset);
            }
            call.retire(mode, life::Outcome::Rejected);
            schedule::ControlTurn::idle()
        }
    }
}

/// # Safety
/// The original row names the completed Head in this same registered task scope.
pub unsafe fn write_task<'brand, 'row, 'd, ID, R, Flat, F, M, P>(
    row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, R::Incoming, 9, true>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Id<'d, ID>,
    tasks: &mut registry::Table,
    index: &mut registry::Index<fixed::Id<'brand, 'd, ID>>,
    mut scope: Pin<
        &mut scope::Scope<'brand, fixed::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>>,
    >,
    quotas: &mut Flat::Quotas,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    'd: 'row,
    ID: Identity + 'd,
    R: RequestTypes<'d>,
    Flat: sark_core::manifold::task::Storage<'d> + Queued<'d, ID, R>,
    F: section::rules::Policy,
    M: state::Transitions<Id<'d, ID>>,
    P: server::app::Response<Id<'d, ID>>,
{
    if !connection.streams().headers().is_ready() {
        return schedule::ControlTurn::blocked(conn::DataBlock::Egress).apply(row);
    }
    let key = row.key();
    let Some(registered) = tasks.entry(index, key) else {
        drop(row.into_uninit());
        reject::<_, _, _, _, true>(
            connection,
            identify(owner, key),
            numbers::ErrorCode::InternalError,
            mode,
        );
        return schedule::ControlTurn::idle();
    };
    let mut entries = scope.as_mut().scope();
    let entry: fixed::Entry<'_, 'd, Flat, Target<'d, ID>, Target<'d, ID>> = unsafe {
        o3::depot::raw::Proof::<_, o3::depot::index::Initialized<()>>::new((
            entries.as_mut(),
            registered.task().position(),
        ))
    }
    .into();
    unsafe {
        Flat::consume_head(
            entry, registered, row, quotas, connection, owner, mode, report,
        )
    }
}

pub unsafe fn write_head<'row, 'd, I, F, E, C: Copy, M, P, T, const N: usize, const TASK: bool>(
    mut input: Output<'row, 'd, I, N, true, true, true>,
    connection: &mut Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    owner: C,
    end: ControlFlow<life::Outcome, T>,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    I: OutputLayout<'d>,
    F: rules::Policy,
    E: event::Evidence,
    M: state::Transitions<C>,
    P: Diagnostics<C, M, E, TASK>,
    T: StreamEnd<'d, C>,
{
    let key = input.key();
    let call = identify(owner, key);
    let (writer, progress) = match streams::Writer::resume(connection, key) {
        Ok(value) => value,
        Err(error) => {
            drop(input);
            let code = error.code();
            report.before(mode, call, &error);
            let error = report.after(call, error);
            if let ControlFlow::Continue(task) = end {
                unsafe { task.cancel(call, mode) };
            }
            reject::<_, _, _, _, TASK>(connection, call, code, mode);
            drop(error);
            return schedule::ControlTurn::idle();
        }
    };
    let end = if TASK {
        match input.head().state {
            sark_core::manifold::task::response::State::Complete(outcome) => {
                ControlFlow::Break(outcome)
            }
            sark_core::manifold::task::response::State::Streaming => end,
        }
    } else {
        end
    };
    unsafe {
        head::<_, _, _, _, _, _, _, N, true, true, TASK, false>(
            input, writer, progress, owner, end, mode, report,
        )
    }
}

/// # Safety
/// This exact Body owns the nonempty Pending published by its original producer.
pub unsafe fn write_body<'row, 'd, I, F, E, C: Copy, M, P, T, const N: usize, const TASK: bool>(
    mut input: Output<'row, 'd, I, N, true, false, true>,
    connection: &mut Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    owner: C,
    end: ControlFlow<life::Outcome, T>,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    I: OutputLayout<'d>,
    F: rules::Policy,
    E: event::Evidence,
    M: state::Transitions<C>,
    P: Diagnostics<C, M, E, TASK>,
    T: StreamEnd<'d, C>,
{
    let key = input.key();
    let call = identify(owner, key);
    let writer = match streams::Writer::new(connection, key) {
        Ok(value) => value,
        Err(error) => {
            let code = error.code();
            report.before(mode, call, &error);
            let charge = if TASK && M::ENABLED {
                input.pending().retention()
            } else {
                o3::buffer::hold::Charge::default()
            };
            drop(input);
            if TASK && M::ENABLED {
                owners::Projection::new(mode).apply(sark_http::owner::Effect::new(
                    call,
                    charge,
                    sark_http::owner::Change::StagingReleased(cause::Staging::Reset),
                ));
            }
            let error = report.after(call, error);
            if let ControlFlow::Continue(task) = end {
                unsafe { task.cancel(call, mode) };
            }
            reject::<_, _, _, _, TASK>(connection, call, code, mode);
            drop(error);
            return schedule::ControlTurn::from_step(
                schedule::DataTurn::Idle,
                schedule::WorkClass::Data,
            );
        }
    };
    let end = match I::state(input.state()) {
        sark_core::manifold::task::response::State::Complete(outcome) => {
            ControlFlow::Break(outcome)
        }
        sark_core::manifold::task::response::State::Streaming => end,
    };
    unsafe {
        send::<_, _, _, _, _, _, _, N, true, true, TASK>(input, writer, owner, end, mode, report)
    }
}

/// # Safety
/// This exact selected Duplex owns the connection's established duplex hold.
pub unsafe fn write_duplex<'row, 'd, I, D, Tag: Copy, F, Owner: Copy, M, P>(
    mut row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, true>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Owner,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    D: sark_core::duplex::Session<'d>,
    F: section::rules::Policy,
    M: state::Transitions<Owner>,
    P: server::app::Response<Owner>,
{
    use sark_core::{
        duplex::{
            input::{Feed, Work},
            machine,
        },
        manifold::schedule::{ControlTurn, DataTurn, WorkClass},
    };
    let key = row.key();
    let pointer = row
        .as_mut_ptr()
        .cast::<server::response::raw::DuplexState<Tag, response::input::Input<'d, D>>>();
    let step = {
        let duplex = unsafe { &mut (*pointer.as_ptr()).input };
        let mut bytes = [];
        let mut output = o3::buffer::write::raw::Slice::new(&mut bytes);
        let (prepared, feed) = duplex.prepare(output.stage(), &mut Vec::new());
        let step = match prepared {
            Ok(None) => machine::Transaction::Idle,
            Err(error) => machine::Transaction::Violation(error),
            Ok(Some(mut emission)) => {
                let end = emission.end();
                let output = emission.output();
                let parent = std::ptr::NonNull::from(&mut *output);
                match output {
                    Some(data) => {
                        let data = std::ptr::NonNull::from(data);
                        let boundary = match end {
                            machine::End::Open => Boundary::More,
                            machine::End::FinishOutput | machine::End::FinishSession => {
                                Boundary::End
                            }
                        };
                        let result = {
                            match streams::Writer::new(connection, key) {
                                Ok(mut writer) => unsafe {
                                    writer.send_data(
                                        data,
                                        parent,
                                        boundary,
                                        &mut owners::Sink::new(mode, owner),
                                    )
                                },
                                Err(error) => Err(error),
                            }
                        };
                        match result {
                            Ok(ControlFlow::Break(block)) => {
                                emission.pending(ControlFlow::Break(block))
                            }
                            Ok(ControlFlow::Continue(_)) => {
                                if emission.output().is_none() {
                                    machine::Transaction::Committed {
                                        receipt: ControlFlow::Continue(()),
                                        after: emission.commit(),
                                    }
                                } else {
                                    emission.pending(ControlFlow::Continue(()))
                                }
                            }
                            Err(error) => {
                                let code = reported(owner, key, error, mode, report);
                                machine::Transaction::Rejected(emission.reject(code))
                            }
                        }
                    }
                    None => match end {
                        machine::End::Open => machine::Transaction::Committed {
                            receipt: ControlFlow::Continue(()),
                            after: emission.commit(),
                        },
                        machine::End::FinishOutput | machine::End::FinishSession => {
                            let result = {
                                match streams::Writer::new(connection, key) {
                                    Ok(mut writer) => writer.send_parts(
                                        &[],
                                        &[],
                                        Boundary::End,
                                        streams::Limit::QUANTUM,
                                    ),
                                    Err(error) => Err(error),
                                }
                            };
                            match result {
                                Ok(ControlFlow::Continue(_)) => machine::Transaction::Committed {
                                    receipt: ControlFlow::Continue(()),
                                    after: emission.commit(),
                                },
                                Ok(ControlFlow::Break(block)) => {
                                    emission.pending(ControlFlow::Break(block))
                                }
                                Err(error) => {
                                    let code = reported(owner, key, error, mode, report);
                                    machine::Transaction::Rejected(emission.reject(code))
                                }
                            }
                        }
                    },
                }
            }
        };
        match feed {
            Feed::Idle | Feed::Consumed(()) => {}
        }
        step
    };
    let code = match step {
        machine::Transaction::Idle => {
            return ControlTurn::from_step(DataTurn::Idle, WorkClass::Data).apply(row);
        }
        machine::Transaction::Pending {
            receipt: ControlFlow::Break(block),
        } => {
            return ControlTurn::from_step(DataTurn::Blocked(block), WorkClass::Data).apply(row);
        }
        machine::Transaction::Pending {
            receipt: ControlFlow::Continue(()),
        }
        | machine::Transaction::Committed {
            after: machine::After::Turn,
            ..
        } => {
            return ControlTurn::from_step(DataTurn::Progress(WorkClass::Data), WorkClass::Data)
                .apply(row);
        }
        machine::Transaction::Committed {
            after: machine::After::Idle,
            ..
        } => {
            let step = match unsafe { &(*pointer.as_ptr()).input }.work() {
                Work::Idle => DataTurn::Idle,
                Work::Ready => DataTurn::Progress(WorkClass::Data),
            };
            return ControlTurn::from_step(step, WorkClass::Data).apply(row);
        }
        machine::Transaction::Committed {
            after: machine::After::Finished,
            ..
        } => {
            unsafe { pointer.as_ptr().drop_in_place() };
            drop(row.into_uninit());
            unsafe { connection.release_duplex(key) };
            identify(owner, key).retire(mode, life::Outcome::Completed);
            return ControlTurn::from_step(DataTurn::Complete, WorkClass::Data);
        }
        machine::Transaction::Rejected(code) => code,
        machine::Transaction::Violation(
            machine::Violation::OutputAfterFinish | machine::Violation::PrefixPending,
        ) => numbers::ErrorCode::InternalError,
    };
    unsafe { pointer.as_ptr().drop_in_place() };
    drop(row.into_uninit());
    unsafe { connection.release_duplex(key) };

    reject::<_, _, _, _, true>(connection, identify(owner, key), code, mode);
    ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
}

/// # Safety
/// The selected DuplexHead owns the still-live hold and pending HPACK transaction.
pub unsafe fn write_duplex_head<'row, 'd, I, D, Tag: Copy, F, Owner: Copy, M, P>(
    mut row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, true>,
    duplex_tag: Tag,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Owner,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    D: sark_core::duplex::Session<'d>,
    F: section::rules::Policy,
    M: state::Transitions<Owner>,
    P: server::app::Response<Owner>,
{
    let key = row.key();
    let pointer = row
        .as_mut_ptr()
        .cast::<server::response::raw::DuplexState<Tag, response::input::Input<'d, D>>>();
    let call = identify(owner, key);
    match connection.streams().headers().try_commit(key) {
        Ok(ControlFlow::Break(_)) => {
            schedule::ControlTurn::blocked(conn::DataBlock::Egress).apply(row)
        }
        Ok(ControlFlow::Continue(())) => {
            if M::ENABLED || M::EXCHANGE_DEADLINES {
                mode.observe(life::Event::ResponseCommitted {
                    exchange: call,
                    body_bytes: 0,
                    charge: o3::buffer::hold::Charge::default(),
                    linked: o3::buffer::hold::Charge::default(),
                });
            }
            unsafe { (*pointer.as_ptr()).tag = duplex_tag };
            schedule::ControlTurn::from_step(
                schedule::DataTurn::Progress(schedule::WorkClass::Data),
                schedule::WorkClass::Data,
            )
            .apply(row)
        }
        Err(error) => {
            unsafe { pointer.as_ptr().drop_in_place() };
            drop(row.into_uninit());
            unsafe { connection.release_duplex(key) };
            let code = reported(owner, key, error, mode, report);

            reject::<_, _, _, _, true>(connection, call, code, mode);
            schedule::ControlTurn::idle()
        }
    }
}

/// # Safety
/// This selected pre-admission Duplex owns head/Buf and the complete Status destination.
pub unsafe fn reject_duplex<'row, 'd, I, Tag: Copy, H, F, C: Copy, M, P>(
    mut row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, true>,
    status: sark_http::payload::response::status::Code,
    status_tag: Tag,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: C,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    I: OutputLayout<'d>,
    F: section::rules::Policy,
    M: state::Transitions<C>,
    P: server::app::Response<C>,
{
    const {
        assert!(size_of::<I>() >= size_of::<server::response::raw::Status<Tag>>());
        assert!(align_of::<I>() >= align_of::<server::response::raw::Status<Tag>>());
    }
    if !connection.streams().headers().is_ready() {
        return schedule::ControlTurn::blocked(conn::DataBlock::Egress).apply(row);
    }
    let product = row
        .as_mut_ptr()
        .cast::<server::response::raw::Duplex<'d, Tag, H, event::Buf<'d>>>();
    let pointer = product.cast::<server::response::raw::Status<Tag>>();
    unsafe {
        product.as_ptr().drop_in_place();
        pointer.as_ptr().write(server::response::raw::Status {
            tag: status_tag,
            code: status,
        });
        write_status::<_, _, _, _, _, _, 9, true>(row, status, connection, owner, mode, report)
    }
}

/// # Safety
/// The selected Duplex product and its successor are in this exact request row.
/// Its Buf belongs to this connection's private ingress Header.
pub unsafe fn respond_duplex<
    'row,
    'env,
    'd,
    I,
    Constructor,
    D,
    Tag: Copy,
    Q,
    Route,
    S,
    F,
    Owner: Copy,
    M,
    P,
    const FAMILY: usize,
    const FINISHED: bool,
>(
    mut row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, true>,
    status_tag: Tag,
    duplex_head_tag: Tag,
    duplex_tag: Tag,
    app: &'env S,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Owner,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    I: OutputLayout<'d>,
    'd: 'env,
    D: sark_core::duplex::Session<'d>,
    Q: sark_core::route::Schema,
    <Q as sark_core::route::Schema>::Body: body::Buffer<'d>,
    for<'value> Q: sark_core::route::Project<
            'd,
            &'value mut <<Q as sark_core::route::Schema>::Body as body::Buffer<'d>>::Ready<'static>,
            Infallible,
        >,
    Route: sark_core::duplex::Route<'env, S, Request = Q>,
    Route::Session: sark_core::duplex::Session<'d>,
    Constructor: sark_core::duplex::Construct<Route::Session, FAMILY, Output = D>,
    F: section::rules::Policy,
    M: state::Transitions<Owner>,
    P: server::app::Response<Owner>,
{
    use sark_core::{duplex, request::raw::Projection, route::Project};
    use sark_http::payload::response::status::Code;
    type Destination<'d, T, D> =
        server::response::raw::DuplexState<T, response::input::Input<'d, D>>;
    const {
        assert!(size_of::<I>() >= size_of::<Destination<'d, Tag, D>>());
        assert!(align_of::<I>() >= align_of::<Destination<'d, Tag, D>>());
    }
    let pointer =
        row.as_mut_ptr()
            .cast::<server::response::raw::Duplex<'d, Tag, RequestHead<Q>, event::Buf<'d>>>();
    if matches!(unsafe { (*pointer.as_ptr()).content_length }, Some(1..)) {
        return unsafe {
            reject_duplex::<_, Tag, RequestHead<Q>, _, _, _, _>(
                row,
                Code::BAD_REQUEST,
                status_tag,
                connection,
                owner,
                mode,
                report,
            )
        };
    }
    if !connection.streams().headers().is_ready() {
        return schedule::ControlTurn::blocked(conn::DataBlock::Egress).apply(row);
    }
    let session = {
        let projected = <Q::Head as Projection<Q>>::borrow::<section::storage::Bytes>(unsafe {
            &(*pointer.as_ptr()).head
        });
        let mut ready = <<Q as sark_core::route::Schema>::Body as body::Buffer<'d>>::empty_at(&[]);
        match <Q as Project<
            'd,
            &mut <<Q as sark_core::route::Schema>::Body as body::Buffer<'d>>::Ready<'static>,
            Infallible,
        >>::try_view(&projected, &mut ready)
        {
            Ok(request) => Ok(<Route as duplex::Route<'env, S>>::open::<_, _, Infallible>(
                request, app,
            )),
            Err(error) => Err(<Q as Project<
                'd,
                &mut <<Q as sark_core::route::Schema>::Body as body::Buffer<'d>>::Ready<'static>,
                Infallible,
            >>::reject(error)
            .status()),
        }
    };
    let session = match session {
        Ok(session) => session,
        Err(status) => {
            return unsafe {
                reject_duplex::<_, Tag, RequestHead<Q>, _, _, _, _>(
                    row, status, status_tag, connection, owner, mode, report,
                )
            };
        }
    };
    let key = row.key();
    let target = pointer.cast::<Destination<'d, Tag, D>>();
    unsafe { core::ptr::addr_of_mut!((*pointer.as_ptr()).head).drop_in_place() };
    let session = <Constructor as duplex::Construct<_, FAMILY>>::construct(session);
    let body = unsafe { core::ptr::addr_of!((*pointer.as_ptr()).body).read() };
    let value = if FINISHED {
        response::input::Input::finished(session, body)
    } else {
        response::input::Input::open(session, body)
    };
    unsafe {
        target.as_ptr().write(server::response::raw::DuplexState {
            tag: duplex_head_tag,
            input: value,
        });
    }
    if let Err(error) = connection.streams().headers().prepare(
        key,
        sark_http::field::Response::new(Code::OK, ()),
        Boundary::More,
    ) {
        let code = reported(owner, key, error, mode, report);
        unsafe { target.as_ptr().drop_in_place() };
        drop(row.into_uninit());

        reject::<_, _, _, _, true>(connection, identify(owner, key), code, mode);
        return schedule::ControlTurn::idle();
    }
    unsafe {
        connection.hold_duplex(key);
        write_duplex_head::<_, D, Tag, _, _, _, _>(row, duplex_tag, connection, owner, mode, report)
    }
}

pub trait ConsumeHead<'d, Flat, Route, const N: usize>:
    Copy
    + fixed::selected::Variant<
        Flat,
        Value = sark_core::manifold::task::Head<'d, Self, Self::Completed>,
    >
{
    type Completed;

    /// # Safety
    /// vacant and registered name this exact task. incoming owns either its
    /// published empty marker or the complete unpublished output vacancy.
    /// Headers are admitted idle and the same connection remains exclusive.
    unsafe fn consume<'slot, 'reg, 'row, ID, Fields, I, Queue, Task, M, P, const LIVE: bool>(
        vacant: fixed::selected::Vacant<'slot, 'd, Flat, Target<'d, ID>, Queue>,
        id: sark_http::request::Id<'d>,
        completed: Self::Completed,
        registered: registry::Entry<'reg, Task>,
        incoming: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
        quota: [&mut u32; N],
        connection: &mut Connection<'d, crate::ServerRole, Fields, Shared<resident::State<'d>>>,
        conn: Id<'d, ID>,
        mode: &mut M,
        report: &mut P,
    ) -> schedule::ControlTurn<conn::DataBlock>
    where
        'd: 'row,
        ID: Identity + 'd,
        Fields: section::rules::Policy,
        I: OutputLayout<'d>,
        Queue: fixed::selected::Placement<'slot, 'd, Source = Target<'d, ID>>,
        M: state::Transitions<Id<'d, ID>>,
        P: server::app::Response<Id<'d, ID>>;
}

/// # Safety
/// vacant retains this registered task and completed is its sole response value.
/// incoming belongs to the same stream; headers retain their idle admission.
pub unsafe fn consume_stream<
    'slot,
    'reg,
    'row,
    'd,
    ID,
    Fields,
    Flat,
    I,
    Queue,
    BodyCase,
    Route,
    V,
    M,
    P,
    Task,
    const N: usize,
    const LIVE: bool,
>(
    mut vacant: fixed::selected::Vacant<'slot, 'd, Flat, Target<'d, ID>, Queue>,
    id: sark_http::request::Id<'d>,
    completed: V,
    registered: registry::Entry<'reg, Task>,
    incoming: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    body_tag: BodyCase,
    quota: [&mut u32; N],
    connection: &mut Connection<'d, crate::ServerRole, Fields, Shared<resident::State<'d>>>,
    conn: Id<'d, ID>,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    'd: 'row,
    ID: Identity + 'd,
    Fields: section::rules::Policy,
    I: OutputLayout<'d>,
    Queue: fixed::selected::Placement<'slot, 'd, Source = Target<'d, ID>>,
    BodyCase: Copy
        + fixed::selected::Variant<Flat, Value = sark_core::manifold::task::Body<BodyCase, V::Stream>>,
    V: sark_http::payload::response::dispatch::Response<'d, 'd, Route, Infallible>,
    M: server::state::Transitions<Id<'d, ID>>,
    P: server::app::Response<Id<'d, ID>>,
{
    use sark_core::manifold::schedule::ControlTurn;
    const {
        assert!(N <= 1);
    }
    let key = incoming.key();
    let call = identify(conn, key);
    let mut output = unsafe { Output::empty(incoming, life::Outcome::Completed) };
    let error = 'unwritten: {
        let prepared;
        {
            let encoder = unsafe {
                server::response::Encoder::<_, M, _, Id<'d, ID>, true>::new(
                    (&mut *connection, key),
                    output.head(),
                    Some(id),
                    (vacant.borrow::<BodyCase>(), body_tag),
                )
            };
            let done = <V as sark_http::payload::response::dispatch::Response<
                'd,
                'd,
                Route,
                Infallible,
            >>::consume(completed, encoder);
            match done {
                Ok(parts) => prepared = parts,
                Err(error) => break 'unwritten error,
            }
        }
        let (writer, error) = 'unprepared: {
            let ready;
            let source;
            {
                let prepared = prepared;
                match prepared {
                    Ok(parts) => (ready, source) = parts,
                    Err(error) => break 'unprepared error,
                }
            }
            'no_stream: {
                {
                    let source = source;
                    match source {
                        Some(source) => drop(source.into_uninit()),
                        None => break 'no_stream,
                    }
                }
                let mut source = unsafe { vacant.assume_init::<BodyCase>() };
                if !LIVE {
                    source.target().reported();
                }
                let source = source.idle();
                let (writer, progress) = ready.commit();
                let progress =
                    progress.map(|progress| progress.map_break(|_| conn::DataBlock::Egress));
                return unsafe {
                    head::<_, _, _, _, _, _, _, 9, LIVE, false, true, true>(
                        output,
                        writer,
                        progress,
                        conn,
                        ControlFlow::Continue((source, registered, quota)),
                        mode,
                        report,
                    )
                };
            }
            // No stream was installed. Preserve the original commit-before-quota-return order.
            let (mut writer, progress) = ready.commit();
            let progress = match progress {
                Ok(progress) => progress.map_break(|_| conn::DataBlock::Egress),
                Err(error) => {
                    drop(output);
                    writer.discard_pending();
                    let code = error.code();
                    server::runtime::app::response(mode, call, &error, report);
                    release_completed(vacant, registered, quota);
                    if let Some(retired) = writer.reset::<event::Retirement>(code) {
                        server::task::release_retired(mode, conn, retired, cause::Staging::Reset);
                    }
                    call.retire(mode, life::Outcome::Rejected);
                    return ControlTurn::idle();
                }
            };
            release_completed(vacant, registered, quota);
            return unsafe {
                head::<_, _, _, _, _, _, Infallible, 9, LIVE, false, true, false>(
                    output,
                    writer,
                    Ok(progress),
                    conn,
                    ControlFlow::Break(life::Outcome::Completed),
                    mode,
                    report,
                )
            };
        };
        drop(output);
        let code = error.code();
        server::runtime::app::response(mode, call, &error, report);
        release_completed(vacant, registered, quota);
        if let Some(retired) = writer.reset::<event::Retirement>(code) {
            server::task::release_retired(mode, conn, retired, cause::Staging::Reset);
        }
        call.retire(mode, life::Outcome::Rejected);
        return ControlTurn::idle();
    };
    drop(output);
    let code = error.code();
    server::runtime::app::response(mode, call, &error, report);
    release_completed(vacant, registered, quota);
    if let Some(retired) = connection.streams().retire(key, code) {
        server::task::release_retired(mode, conn, retired, cause::Staging::Reset);
    }
    call.retire(mode, life::Outcome::Rejected);
    ControlTurn::idle()
}

/// # Safety
/// vacant retains this registered task and completed is its sole response value.
/// incoming belongs to the same stream; headers retain their idle admission.
pub unsafe fn consume_complete<
    'slot,
    'reg,
    'row,
    'd,
    ID,
    Fields,
    Flat,
    I,
    Queue,
    Destination,
    Route,
    V,
    M,
    P,
    Task,
    const N: usize,
    const LIVE: bool,
>(
    vacant: fixed::selected::Vacant<'slot, 'd, Flat, Target<'d, ID>, Queue>,
    id: sark_http::request::Id<'d>,
    completed: V,
    registered: registry::Entry<'reg, Task>,
    incoming: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    destination: Destination,
    quota: [&mut u32; N],
    connection: &mut Connection<'d, crate::ServerRole, Fields, Shared<resident::State<'d>>>,
    conn: Id<'d, ID>,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    'd: 'row,
    ID: Identity + 'd,
    Fields: section::rules::Policy,
    I: OutputLayout<'d>,
    Queue: fixed::selected::Placement<'slot, 'd, Source = Target<'d, ID>>,
    Destination: sark_core::manifold::task::response::StreamSlot<V::Stream, Owner = ()>,
    V: sark_http::payload::response::dispatch::Response<'d, 'd, Route, Infallible>,
    M: server::state::Transitions<Id<'d, ID>>,
    P: server::app::Response<Id<'d, ID>>,
{
    use sark_core::manifold::schedule::ControlTurn;
    const {
        assert!(N <= 1);
    }
    let key = incoming.key();
    let call = identify(conn, key);
    let mut output = unsafe { Output::empty(incoming, life::Outcome::Completed) };
    let encoder = unsafe {
        server::response::Encoder::<_, M, _, Id<'d, ID>, true>::new(
            (&mut *connection, key),
            output.head(),
            Some(id),
            destination,
        )
    };
    let done =
        <V as sark_http::payload::response::dispatch::Response<'d, 'd, Route, Infallible>>::consume(
            completed, encoder,
        );
    let prepared = match done {
        Ok(done) => done,
        Err(error) => {
            drop(output);
            let code = error.code();
            server::runtime::app::response(mode, call, &error, report);
            release_completed(vacant, registered, quota);
            if let Some(retired) = connection.streams().retire(key, code) {
                server::task::release_retired(mode, conn, retired, cause::Staging::Reset);
            }
            call.retire(mode, life::Outcome::Rejected);
            return ControlTurn::idle();
        }
    };
    let prepared = match prepared {
        Ok((prepared, ())) => prepared,
        Err((writer, error)) => {
            drop(output);
            let code = error.code();
            server::runtime::app::response(mode, call, &error, report);
            release_completed(vacant, registered, quota);
            if let Some(retired) = writer.reset::<event::Retirement>(code) {
                server::task::release_retired(mode, conn, retired, cause::Staging::Reset);
            }
            call.retire(mode, life::Outcome::Rejected);
            return ControlTurn::idle();
        }
    };
    // No stream was installed. Preserve the original commit-before-quota-return order.
    let (mut writer, progress) = prepared.commit();
    let progress = match progress {
        Ok(progress) => progress.map_break(|_| conn::DataBlock::Egress),
        Err(error) => {
            drop(output);
            writer.discard_pending();
            let code = error.code();
            server::runtime::app::response(mode, call, &error, report);
            release_completed(vacant, registered, quota);
            if let Some(retired) = writer.reset::<event::Retirement>(code) {
                server::task::release_retired(mode, conn, retired, cause::Staging::Reset);
            }
            call.retire(mode, life::Outcome::Rejected);
            return ControlTurn::idle();
        }
    };
    release_completed(vacant, registered, quota);
    unsafe {
        head::<_, _, _, _, _, _, Infallible, 9, LIVE, false, true, false>(
            output,
            writer,
            Ok(progress),
            conn,
            ControlFlow::Break(life::Outcome::Completed),
            mode,
            report,
        )
    }
}

pub fn resume_body<'d, ID, Flat, Case, S>(
    mut entry: fixed::Entry<'_, 'd, Flat, Target<'d, ID>, Target<'d, ID>, Case>,
) where
    ID: Identity + 'd,
    Case: fixed::selected::Variant<Flat, Value = sark_core::manifold::task::Body<Case, S>>,
{
    entry.value().clear_held();
    entry.wake();
}

pub(in crate::server) fn reject<
    'd,
    C: Copy,
    F: section::rules::Policy,
    E: event::Evidence,
    M: life::Mode<C, stream::Key>,
    const TASK: bool,
>(
    connection: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        section::rules::RejectPush,
        E,
    >,
    call: life::exchange::Id<C, stream::Key>,
    code: numbers::ErrorCode,
    mode: &mut M,
) {
    if TASK {
        if let Some(retired) = connection.streams().retire(call.stream(), code) {
            server::task::release_retired(mode, call.connection(), retired, cause::Staging::Reset);
        }
        call.retire(mode, life::Outcome::Rejected);
    } else {
        connection.streams().cancel(call.stream(), code);
    }
}

impl<C: Copy> Transitions<C> for life::mode::Disabled {
    const EXCHANGE_DEADLINES: bool = false;

    fn progress(&mut self, _: life::exchange::Id<C, stream::Key>) {}
    fn started(&mut self, _: life::exchange::Id<C, stream::Key>) {}
    fn ready(&mut self, _: life::exchange::Id<C, stream::Key>) {}
    fn cancel(&mut self, _: stream::Key) {}
}
/// # Safety
/// Every preceding request field and credit loan has ended. The original vacant
/// row owns the complete generated Status destination until publication.
pub(in crate::server) unsafe fn status<'d, I, Tag: Copy, C: Copy, F, E, M, const N: usize, const TASK: bool>(
    mut root: schedule::Vacancy<'_, stream::Key, I, N>,
    tag: Tag,
    code: sark_http::payload::response::status::Code,
    connection: &machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    connection_id: C,
    max_outbound_bytes: usize,
    mode: &mut M,
) where
    F: section::rules::Policy,
    E: event::Evidence,
    M: state::Transitions<C>,
{
    const {
        assert!(
            std::mem::size_of::<I>() >= std::mem::size_of::<server::response::raw::Status<Tag>>()
        );
        assert!(
            std::mem::align_of::<I>() >= std::mem::align_of::<server::response::raw::Status<Tag>>()
        );
    }
    let blocked = connection.output().len() >= max_outbound_bytes;
    let key = root.key();
    let pointer = root.as_mut_ptr().cast::<u8>();
    unsafe {
        pointer
            .byte_add(std::mem::offset_of!(
                server::response::raw::Status<Tag>,
                code
            ))
            .cast::<sark_http::payload::response::status::Code>()
            .as_ptr()
            .write(code);
        pointer.cast::<Tag>().as_ptr().write(tag);
    }
    let mut entry = unsafe { root.assume_init() };
    entry.move_to_back(if blocked {
        o3::depot::array::Index::<N>::at::<4>()
    } else {
        o3::depot::array::Index::<N>::at::<0>()
    });
    if TASK {
        state::Transitions::ready(mode, life::exchange::Id::new(connection_id, key));
    }
}

pub(in crate::server) unsafe fn queue_status<'d, I, Tag: Copy, C: Copy, F, E, M, const N: usize, const TASK: bool>(
    requests: &mut schedule::Records<stream::Key, I, N>,
    connection: &machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    connection_id: C,
    key: stream::Key,
    max_outbound_bytes: usize,
    code: sark_http::payload::response::status::Code,
    tag: Tag,
    mode: &mut M,
) -> Result<(), numbers::ErrorCode>
where
    F: section::rules::Policy,
    E: event::Evidence,
    M: state::Transitions<C>,
{
    let (root, ()) = requests.try_vacant(key, ()).map_err(rejected)?;
    unsafe {
        status::<_, _, _, _, _, _, N, TASK>(
            root,
            tag,
            code,
            connection,
            connection_id,
            max_outbound_bytes,
            mode,
        )
    };
    Ok(())
}

fn rejected(failure: sark_core::manifold::schedule::Insert<stream::Key, ()>) -> numbers::ErrorCode {
    use sark_core::manifold::schedule::Insert;
    match failure {
        Insert::Full { .. } => numbers::ErrorCode::EnhanceYourCalm,
        Insert::Occupied { .. } | Insert::Excluded { .. } => numbers::ErrorCode::InternalError,
    }
}

pub unsafe fn cancel<'brand, 'd, ID, Flat>(
    mut tasks: pin::Pin<
        &mut dope::core::executor::task::storage::scope::Scope<
            'brand,
            dope::core::executor::task::storage::fixed::schedule::Storage<
                'd,
                Flat,
                ID,
                Target<'d, ID>,
                Target<'d, ID>,
            >,
        >,
    >,
    quotas: &mut Flat::Quotas,
    task: registry::Removed<
        '_,
        dope::core::executor::task::storage::fixed::schedule::Id<'brand, 'd, ID>,
    >,
) -> bool
where
    ID: Identity + 'd,
    Flat: sark_core::manifold::task::Storage<'d>,
{
    let mut entries = tasks.as_mut().scope();
    let entry = unsafe {
        o3::depot::raw::Proof::<_, o3::depot::index::Initialized<()>>::new((
            entries.as_mut(),
            task.task().position(),
        ))
    }
    .into();
    let target = Flat::cancel(entry, quotas);
    drop(task);
    target.unreported()
}

pub unsafe fn receive_pending_duplex<
    'row,
    'd,
    I,
    Tag: Copy,
    H,
    C: Copy,
    F,
    M,
    const DATA: usize,
    const FINISHED: bool,
>(
    mut row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, true>,
    finished_tag: Tag,
    data: [event::DataPayload<'d>; DATA],
    boundary: Boundary,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: C,
    mode: &mut M,
) where
    F: section::rules::Policy,
    M: state::Transitions<C>,
{
    const {
        assert!(DATA <= 1);
    }
    let key = row.key();
    let call = identify(owner, key);
    if DATA != 0 {
        state::Transitions::progress(mode, call);
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(call));
        }
    }
    let result = 'applied: {
        if FINISHED {
            for data in data {
                data.discard();
            }
            break 'applied if DATA != 0 {
                Err(numbers::ErrorCode::ProtocolError)
            } else {
                Ok(())
            };
        }
        let product = unsafe {
            &mut *row
                .as_mut_ptr()
                .cast::<server::response::raw::Duplex<'d, Tag, H, event::Buf<'d>>>()
                .as_ptr()
        };
        for data in data {
            if let Err(error) = unsafe { data.try_append(&mut product.body) } {
                let (data, error) = error.into_parts();
                M::diagnostic(mode, &error);
                data.discard();
                break 'applied Err(payload::Error::Segments(error).code());
            }
        }
        if matches!(boundary, Boundary::End) {
            product.tag = finished_tag;
        }
        Ok(())
    };
    match result {
        Ok(()) => drop(row),
        Err(code) => {
            let mut vacant = row.into_uninit();
            unsafe {
                vacant
                    .as_mut_ptr()
                    .cast::<server::response::raw::Duplex<'d, Tag, H, event::Buf<'d>>>()
                    .as_ptr()
                    .drop_in_place()
            };
            server::response::raw::retire::<_, _, _, _, true, false>(
                connection, owner, key, mode, code,
            );
            drop(vacant);
            call.retire(mode, life::Outcome::Rejected);
        }
    }
}

/// # Safety
/// This is the selected live Duplex output and its original held stream.
pub unsafe fn receive_duplex<
    'row,
    'd,
    I,
    D,
    Tag: Copy,
    C: Copy,
    F,
    M,
    const DATA: usize,
    const HEAD: bool,
>(
    mut row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, true>,
    data: [event::DataPayload<'d>; DATA],
    boundary: Boundary,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: C,
    mode: &mut M,
) where
    D: sark_core::duplex::Session<'d>,
    F: section::rules::Policy,
    M: state::Transitions<C>,
{
    use sark_core::duplex::input::PushError;
    const {
        assert!(DATA <= 1);
    }
    let key = row.key();
    let call = identify(owner, key);
    if DATA != 0 {
        state::Transitions::progress(mode, call);
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(call));
        }
    }
    let applied = 'applied: {
        let duplex = &mut unsafe {
            &mut *row
                .as_mut_ptr()
                .cast::<server::response::raw::DuplexState<Tag, response::input::Input<'d, D>>>()
                .as_ptr()
        }
        .input;
        for data in data {
            if let Err(error) = duplex.push(data, boundary) {
                let code = match error {
                    PushError::Buffer(rejected) => {
                        let (data, error) = rejected.into_parts();
                        data.discard();
                        error.code()
                    }
                    PushError::Finished(data) => {
                        data.discard();
                        numbers::ErrorCode::ProtocolError
                    }
                    PushError::Finish { input: data, error } => {
                        data.discard();
                        response::input::finish_error(error)
                    }
                };
                break 'applied Err(code);
            }
        }
        if DATA == 0 {
            if let Err(error) = duplex.finish() {
                break 'applied Err(response::input::finish_error(error));
            }
        }
        Ok(())
    };
    match applied {
        Ok(()) => {
            if !HEAD {
                let lane = o3::depot::array::Index::<9>::at::<1>();
                if row.lane() != Some(lane) {
                    row.move_to_back(lane);
                }
            }
        }
        Err(code) => {
            let mut vacant = row.into_uninit();
            server::response::raw::retire::<_, _, _, _, true, false>(
                connection, owner, key, mode, code,
            );
            if HEAD {
                connection.streams().headers().discard(key);
            }
            unsafe {
                vacant
                    .as_mut_ptr()
                    .cast::<server::response::raw::DuplexState<Tag, response::input::Input<'d, D>>>(
                    )
                    .as_ptr()
                    .drop_in_place();
                connection.release_duplex(key);
            }
            drop(vacant);
            call.retire(mode, life::Outcome::Rejected);
        }
    }
}

/// # Safety
/// The original row owns the final output place and all input field loans.
/// Head and value own the completed request, disjoint from that output or moved
/// before overlap. Work and idle-header admissions retain this connection loan.
pub(in crate::server) unsafe fn execute<
    'row,
    'd,
    I,
    Q,
    C,
    Route,
    S,
    H,
    V,
    F,
    E,
    Owner: Copy,
    M,
    P,
    A,
    const N: usize,
    const LIVE: bool,
    const TASK: bool,
>(
    mut row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
    head: H,
    mut value: V,
    connection: &mut Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    owner: Owner,
    app: &S,
    storage: A,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    I: OutputLayout<'d>,
    Q: sark_core::route::Schema<Body = C>,
    C: body::Buffer<'d>,
    H: core::borrow::Borrow<RequestHead<Q>>,
    V: core::borrow::BorrowMut<<C as body::Codec<'d>>::Output<Infallible, Infallible>>,
    Route: sark_core::manifold::Route<S, Request = Q>,
    for<'v> Q: sark_core::route::Project<
            'd,
            &'v mut <C as body::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    for<'v> Route: sark_core::manifold::Invoke<
            'd,
            S,
            &'v mut <C as body::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    F: rules::Policy,
    E: event::Evidence,
    M: state::Transitions<Owner>,
    P: Diagnostics<Owner, M, E, TASK>,
    A: sark_core::manifold::task::response::StreamSlot<Route::Stream<'d>>,
    A::Owner: Stored<'d, Owner>,
{
    use sark_core::{
        manifold::{Invoke, schedule::ControlTurn, task::response::State},
        request::raw::Projection,
        route::Project,
    };
    use sark_http::payload::response::dispatch;
    const {
        assert!(size_of::<I>() >= size_of::<server::response::raw::HeadLayout<'d, I::HeadTag>>());
        assert!(align_of::<I>() >= align_of::<server::response::raw::HeadLayout<'d, I::HeadTag>>());
    }
    let key = row.key();
    let call = identify(owner, key);
    let destination = unsafe { server::response::raw::head_ptr::<I::HeadTag, I>(row.as_mut_ptr()) };
    let mut target = server::response::raw::head(
        unsafe {
            slot::raw::Vacant::new(&mut *destination.as_ptr().cast::<core::mem::MaybeUninit<_>>())
        },
        State::Complete(life::Outcome::Completed),
        server::response::Count::Pending,
    );
    let encoder = unsafe {
        server::response::Encoder::<_, M, _, Owner, true>::new(
            (&mut *connection, key),
            target.get_mut(),
            None,
            storage,
        )
    };
    let done = 'project: {
        let projected = <Q::Head as Projection<Q>>::borrow::<section::storage::Bytes>(
            core::borrow::Borrow::borrow(&head),
        );
        let error = match <Q as Project<
            'd,
            &mut <C as body::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >>::try_view(
            &projected, core::borrow::BorrowMut::borrow_mut(&mut value)
        ) {
            Ok(request) => {
                break 'project <_ as dispatch::Response<'_, 'd, Route, Infallible>>::consume(
                    <Route as Invoke<
                        'd,
                        S,
                        &mut <C as body::Codec<'d>>::Output<Infallible, Infallible>,
                        Infallible,
                    >>::invoke(request, app),
                    encoder,
                );
            }
            Err(error) => error,
        };
        drop(encoder);
        drop(projected);
        if TASK {
            drop(head);
            drop(error);
            drop(value);
            drop(target);
            drop(row.into_uninit());
        } else {
            let vacant = row.into_uninit();
            drop(head);
            drop(error);
            drop(value);
            drop(target);
            drop(vacant);
        }
        reject::<_, _, _, _, TASK>(connection, call, numbers::ErrorCode::InternalError, mode);
        return ControlTurn::idle();
    };
    drop(head);
    drop(value);
    drop(target.into_uninit());
    let output = unsafe { Output::initialized(row) };
    let (prepared, stored) = match done {
        Ok(Ok(parts)) => parts,
        Ok(Err((writer, error))) => {
            return unsafe {
                self::head::<_, _, _, _, _, _, Infallible, N, LIVE, false, TASK, false>(
                    output,
                    writer,
                    Err(error),
                    owner,
                    ControlFlow::Break(life::Outcome::Completed),
                    mode,
                    report,
                )
            };
        }
        Err(error) => {
            drop(output);
            let code = error.code();
            report.before(mode, call, &error);
            let error = report.after(call, error);
            reject::<_, _, _, _, TASK>(connection, call, code, mode);
            drop(error);
            return ControlTurn::idle();
        }
    };
    unsafe {
        commit::<_, _, _, _, _, _, _, N, LIVE, false, TASK>(
            output,
            prepared,
            stored,
            owner,
            life::Outcome::Completed,
            mode,
            report,
        )
    }
}

pub unsafe fn receive<
    'd,
    I,
    F,
    E,
    O,
    Owner: Copy,
    M,
    C,
    H,
    Tag: Copy,
    Prefix,
    const N: usize,
    const TASK: bool,
    const DATA: usize,
    const READY: usize,
>(
    connection: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        o3::buffer::storage::Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    owner: Owner,
    limits: server::Config,
    mut selected: credit::raw::Loan<
        slot::Occupied<
            '_,
            o3::depot::queue::indexed::lanes::entry::raw::Slot<'_, stream::Key, I, N, true>,
        >,
        O,
    >,
    finished_tag: Tag,
    ready: [Tag; READY],
    data: [crate::conn::event::DataPayload<'d>; DATA],
    boundary: Boundary,
    ledger: &mut credit::raw::Ledger<'_, O>,
    mode: &mut M,
) where
    F: rules::Policy,
    E: crate::conn::event::Evidence,
    O: credit::Origin,
    C: body::Buffer<'d>,
    M: server::state::Transitions<Owner>,
{
    const {
        assert!(DATA <= 1 && READY <= 1);
        assert!(
            size_of::<I>()
                >= size_of::<
                    Buffered<
                        Tag,
                        H,
                        body::Body<'d, C, Infallible, Infallible, body::admit::Buffered>,
                        Prefix,
                    >,
                >()
        );
        assert!(
            align_of::<I>()
                >= align_of::<
                    Buffered<
                        Tag,
                        H,
                        body::Body<'d, C, Infallible, Infallible, body::admit::Buffered>,
                        Prefix,
                    >,
                >()
        );
        assert!(
            offset_of!(Buffered<Tag,H,body::Body<'d,C,Infallible,Infallible>,Prefix>,body)
                == offset_of!(Buffered<Tag,H,body::Body<'d,C,Infallible,Infallible,body::admit::Buffered>,Prefix>,body)
        );
        assert!(
            READY == 0
                || offset_of!(Buffered<Tag,H,body::Body<'d,C,Infallible,Infallible,body::admit::Buffered>,Prefix>,body)
                    == offset_of!(Buffered<Tag,H,body::Body<'d,C,Infallible,Infallible,body::admit::Buffered,C::Parts>,Prefix>,body)
        );
    }
    let original = selected.as_mut_ptr();
    let pointer = unsafe { (*original.as_ptr()).as_mut_ptr() }.cast::<Buffered<
        Tag,
        H,
        body::Body<'d, C, Infallible, Infallible>,
        Prefix,
    >>();
    let mut input = unsafe { selected.project(pointer) };
    let mut metadata = unsafe { original.as_ptr().read() };
    let selected = input.as_mut_ptr();
    // This address comes from the original complete row, never from the narrower loan.
    let storage = metadata.as_mut_ptr();
    let finished =
        storage
            .cast::<Buffered<
                Tag,
                H,
                body::Body<'d, C, Infallible, Infallible, body::admit::Buffered>,
                Prefix,
            >>()
            .as_ptr();
    let destination =
        unsafe { core::ptr::addr_of_mut!((*finished).body).cast::<core::mem::MaybeUninit<_>>() };
    let key = metadata.key();
    let call = life::exchange::Id::new(owner, key);
    let mut receiver = unsafe {
        input
            .into_uninit()
            .project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
                (*selected.as_ptr()).body
            )))
    };
    // No whole-product reference is created after its destructor was disarmed.
    let prefix = unsafe {
        slot::raw::Vacant::new(
            &mut *core::ptr::addr_of_mut!((*selected.as_ptr()).prefix)
                .cast::<core::mem::MaybeUninit<Prefix>>(),
        )
        .assume_init()
    };
    let head = unsafe {
        slot::raw::Vacant::new(
            &mut *core::ptr::addr_of_mut!((*selected.as_ptr()).head)
                .cast::<core::mem::MaybeUninit<H>>(),
        )
        .assume_init()
    };
    if DATA != 0 {
        server::state::Transitions::progress(mode, call);
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(call));
        }
    }
    let (receiver, code) = 'receive: {
        let mut evidence = mode.body(call);
        for data in data {
            let max = receiver.get().max_body();
            let (source, permit) = data.into_parts();
            let result = unsafe {
                body::Body::join(
                    &mut receiver.reborrow(),
                    ledger,
                    &mut evidence,
                    source,
                    connection.ingress_root(),
                    limits.request(max),
                    limits.connection(),
                )
            };
            match result {
                Ok(()) => drop(permit),
                Err(body::PushError::Body(error)) => {
                    drop(permit);
                    drop(evidence);
                    if TASK {
                        M::diagnostic(mode, &error);
                    }
                    break 'receive (receiver, server::payload::Error::Body(error).code());
                }
                Err(body::PushError::Codec(rejected)) => {
                    drop(evidence);
                    let code;
                    if TASK {
                        M::diagnostic(mode, rejected.error());
                        code = server::task::reject_code(<C as body::Buffer<'d>>::reject_join(
                            rejected.error(),
                        ));
                        drop(rejected);
                        drop(permit);
                    } else {
                        let (source, error) = rejected.into_parts();
                        code =
                            server::task::reject_code(<C as body::Buffer<'d>>::reject_join(&error));
                        drop(source);
                        drop(permit);
                        drop(error);
                    }
                    break 'receive (receiver, code);
                }
            }
        }
        if DATA != 0 && matches!(boundary, Boundary::More) {
            drop(evidence);
            drop(receiver.into_uninit());
            drop(head.into_uninit());
            drop(prefix.into_uninit());
            drop(unsafe { metadata.assume_init() });
            return;
        }
        let body = match unsafe { body::Body::into_body_at(receiver, destination) } {
            Ok(body) => body,
            Err(rejected) => {
                let (receiver, error) = rejected.into_parts();
                drop(evidence);
                if TASK {
                    M::diagnostic(mode, &error);
                }
                break 'receive (receiver, server::payload::Error::Body(error).code());
            }
        };
        if TASK {
            unsafe { core::ptr::addr_of_mut!((*selected.as_ptr()).tag).write(finished_tag) };
        }
        for tag in ready {
            let body = body::Body::admit_at(body, ledger, &mut evidence);
            drop(body.into_uninit());
            credit::Evidence::build_ready(&mut evidence);
            drop(evidence);
            drop(head.into_uninit());
            drop(prefix.into_uninit());
            unsafe { core::ptr::addr_of_mut!((*selected.as_ptr()).tag).write(tag) };
            let mut metadata = unsafe { metadata.assume_init() };
            metadata.move_to_back(if connection.output().len() >= limits.max_outbound_bytes {
                o3::depot::array::Index::<N>::at::<4>()
            } else {
                o3::depot::array::Index::<N>::at::<0>()
            });
            server::state::Transitions::ready(mode, call);
            return;
        }
        drop(evidence);
        drop(body.into_uninit());
        drop(head.into_uninit());
        drop(prefix.into_uninit());
        if !TASK {
            unsafe { core::ptr::addr_of_mut!((*selected.as_ptr()).tag).write(finished_tag) };
        }
        let mut metadata = unsafe { metadata.assume_init() };
        if !TASK {
            metadata.move_to_back(if connection.output().len() >= limits.max_outbound_bytes {
                o3::depot::array::Index::<N>::at::<4>()
            } else {
                o3::depot::array::Index::<N>::at::<0>()
            });
        }
        return;
    };
    let vacant = metadata.into_uninit();
    drop(prefix);
    drop(head);
    let release = body::Release::release(receiver);
    let code = match release.try_abandon(ledger, &mut mode.body(call)) {
        Ok(()) => code,
        Err(error) => server::payload::Error::Body(body::Error::Credit(error)).code(),
    };
    drop(vacant);
    if TASK {
        reject::<_, _, _, _, true>(connection, call, code, mode);
    } else {
        connection.streams().cancel(key, code);
    }
}

pub unsafe fn receive_finished<
    'd,
    I,
    B: body::Release,
    O,
    C: Copy,
    F,
    E,
    M,
    const N: usize,
    const TASK: bool,
    const DATA: usize,
>(
    mut input: credit::raw::Loan<
        slot::Occupied<
            '_,
            o3::depot::queue::indexed::lanes::entry::raw::Slot<'_, stream::Key, I, N, true>,
        >,
        O,
    >,
    data: [event::DataPayload<'d>; DATA],
    boundary: Boundary,
    ledger: &mut credit::raw::Ledger<'_, O>,
    connection: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        section::rules::RejectPush,
        E,
    >,
    owner: C,
    mode: &mut M,
) where
    O: credit::Origin,
    F: section::rules::Policy,
    E: event::Evidence,
    M: state::Transitions<C>,
{
    const {
        assert!(DATA <= 1);
    }
    let key = input.get().key();
    let call = identify(owner, key);
    if DATA != 0 {
        state::Transitions::progress(mode, call);
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(call));
        }
    }
    for data in data {
        data.discard();
    }
    if DATA == 0 {
        drop(input.into_uninit());
        return;
    }
    let original = input.as_mut_ptr();
    let pointer = unsafe { (*original.as_ptr()).as_mut_ptr() }.cast::<B>();
    let input = unsafe { input.project(pointer) };
    let row = unsafe { original.as_ptr().read() };
    let vacant = row.into_uninit();
    let released = B::release(input).try_abandon(ledger, &mut mode.body(call));
    drop(vacant);
    let code = match released {
        Ok(()) => numbers::ErrorCode::ProtocolError,
        Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
    };
    if TASK {
        reject::<_, _, _, _, true>(connection, call, code, mode);
    } else {
        connection.streams().cancel(key, code);
    }
}

pub fn receive_output<
    'd,
    I,
    O,
    C: Copy,
    M,
    const N: usize,
    const DATA: usize,
    const OBSERVE: bool,
>(
    input: credit::raw::Loan<slot::Occupied<'_, schedule::Entry<'_, stream::Key, I, N>>, O>,
    data: [event::DataPayload<'d>; DATA],
    boundary: Boundary,
    owner: C,
    mode: &mut M,
) where
    O: credit::Origin,
    M: state::Transitions<C>,
{
    const {
        assert!(DATA <= 1);
    }
    if OBSERVE && DATA != 0 {
        let call = identify(owner, input.get().key());
        state::Transitions::progress(mode, call);
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(call));
        }
    }
    for data in data {
        data.discard();
    }
    drop(input.into_uninit());
}

pub unsafe fn receive_ready<'d, I, B, O, F, E, const DATA: usize>(
    mut input: credit::raw::Loan<slot::Occupied<'_, schedule::Entry<'_, stream::Key, I>>, O>,
    data: [event::DataPayload<'d>; DATA],
    connection: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        section::rules::RejectPush,
        E,
    >,
) where
    O: credit::Origin,
    F: section::rules::Policy,
    E: event::Evidence,
{
    const {
        assert!(DATA <= 1);
    }
    for data in data {
        data.discard();
    }
    if DATA == 0 {
        drop(input.into_uninit());
        return;
    }
    let key = input.get().key();
    let original = input.as_mut_ptr();
    let pointer = unsafe { (*original.as_ptr()).as_mut_ptr() }.cast::<B>();
    let input = unsafe { input.project(pointer) };
    let row = unsafe { original.as_ptr().read() };
    let vacant = row.into_uninit();
    drop(input);
    drop(vacant);
    connection
        .streams()
        .cancel(key, numbers::ErrorCode::ProtocolError);
}

/// # Safety
/// Input fields are the original disjoint prefix layout when TASK, or are
/// moved before the output overlaps them when !TASK. The output is admitted.
unsafe fn complete_buffered<
    'row,
    'value,
    'd,
    I,
    Q,
    C,
    Route,
    S,
    H,
    F,
    E,
    Owner: Copy,
    M,
    P,
    A,
    const N: usize,
    const LIVE: bool,
    const TASK: bool,
>(
    row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
    head: H,
    body: slot::Occupied<
        'value,
        body::Body<'d, C, Infallible, Infallible, body::admit::Buffered, C::Parts>,
    >,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>, rules::RejectPush, E>,
    owner: Owner,
    app: &S,
    storage: A,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    I: OutputLayout<'d>,
    Q: sark_core::route::Schema<Body = C>,
    C: body::Buffer<'d>,
    H: core::borrow::Borrow<RequestHead<Q>>,
    Route: sark_core::manifold::Route<S, Request = Q>,
    for<'v> Q: sark_core::route::Project<
            'd,
            &'v mut <C as body::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    for<'v> Route: sark_core::manifold::Invoke<
            'd,
            S,
            &'v mut <C as body::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    F: rules::Policy,
    E: event::Evidence,
    M: state::Transitions<Owner>,
    P: Diagnostics<Owner, M, E, TASK>,
    A: sark_core::manifold::task::response::StreamSlot<Route::Stream<'d>>,
    A::Owner: Stored<'d, Owner>,
{
    let call = identify(owner, row.key());
    let value = match body::flow::raw::complete::<C, Infallible, Infallible>(body) {
        Ok(value) => value,
        Err(rejected) => {
            let (body, error) = rejected.into_parts();
            let code = server::task::reject_code(C::reject_buffered(&error));
            if TASK {
                drop(head);
                drop(body);
                drop(row.into_uninit());
            } else {
                let vacant = row.into_uninit();
                drop(head);
                drop(body);
                drop(vacant);
            }
            drop(storage);
            reject::<_, _, _, _, TASK>(connection, call, code, mode);
            return schedule::ControlTurn::idle();
        }
    };
    if TASK {
        unsafe {
            execute::<I, Q, C, Route, S, _, _, F, E, Owner, M, P, A, N, LIVE, TASK>(
                row, head, value, connection, owner, app, storage, mode, report,
            )
        }
    } else {
        let value = C::into_owned(value);
        unsafe {
            execute::<I, Q, C, Route, S, _, _, F, E, Owner, M, P, A, N, LIVE, TASK>(
                row, head, value, connection, owner, app, storage, mode, report,
            )
        }
    }
}

/// # Safety
/// This selected product is Buffered<Tag,RequestHead<Q>,Body<Parts>,Prefix>.
/// Prefix is () for Sync or the original uninitialized Head place for TASK.
/// TASK's prefix is disjoint from its live head/body. The caller owns the
/// original pump output admission and Work permit before issuing this loan.
pub unsafe fn ready<
    'd,
    I,
    Tag: Copy,
    Prefix,
    Q,
    C,
    Route,
    S,
    O,
    F,
    E,
    Owner: Copy,
    M,
    P,
    A,
    const N: usize,
    const TASK: bool,
>(
    input: credit::raw::Loan<slot::Occupied<'_, schedule::Entry<'_, stream::Key, I, N>>, O>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>, rules::RejectPush, E>,
    owner: Owner,
    app: &S,
    storage: A,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    I: OutputLayout<'d>,
    Q: sark_core::route::Schema<Body = C>,
    C: body::Buffer<'d>,
    O: credit::Origin,
    Route: sark_core::manifold::Route<S, Request = Q>,
    for<'v> Q: sark_core::route::Project<
            'd,
            &'v mut <C as body::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    for<'v> Route: sark_core::manifold::Invoke<
            'd,
            S,
            &'v mut <C as body::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    F: rules::Policy,
    E: event::Evidence,
    M: state::Transitions<Owner>,
    P: Diagnostics<Owner, M, E, TASK>,
    A: sark_core::manifold::task::response::StreamSlot<Route::Stream<'d>>,
    A::Owner: Stored<'d, Owner>,
{
    let mut backing = core::mem::ManuallyDrop::new(input.into_uninit());
    let mut row = unsafe { backing.as_mut_ptr().as_mut().assume_init_read() };
    if !connection.streams().headers().is_ready() {
        return schedule::ControlTurn::blocked(conn::DataBlock::Egress).apply(row);
    }
    let pointer = row.as_mut_ptr().cast::<Buffered<
        Tag,
        RequestHead<Q>,
        body::Body<'d, C, Infallible, Infallible, body::admit::Buffered, C::Parts>,
        Prefix,
    >>();
    let body = unsafe {
        slot::raw::Vacant::new(
            &mut *core::ptr::addr_of_mut!((*pointer.as_ptr()).body).cast::<core::mem::MaybeUninit<
                body::Body<'d, C, Infallible, Infallible, body::admit::Buffered, C::Parts>,
            >>(),
        )
        .assume_init()
    };
    let head = unsafe {
        slot::raw::Vacant::new(
            &mut *core::ptr::addr_of_mut!((*pointer.as_ptr()).head)
                .cast::<core::mem::MaybeUninit<RequestHead<Q>>>(),
        )
        .assume_init()
    };
    if TASK {
        unsafe {
            complete_buffered::<I, Q, C, Route, S, _, F, E, Owner, M, P, A, N, true, TASK>(
                row, head, body, connection, owner, app, storage, mode, report,
            )
        }
    } else {
        let head = head.into_inner();
        unsafe {
            complete_buffered::<I, Q, C, Route, S, _, F, E, Owner, M, P, A, N, true, TASK>(
                row, head, body, connection, owner, app, storage, mode, report,
            )
        }
    }
}

unsafe fn start_buffered<
    'row,
    'value,
    'turn,
    'd,
    I,
    Tag: Copy,
    Prefix,
    Q,
    C,
    Route,
    S,
    F,
    E,
    O,
    Owner: Copy,
    M,
    P,
    A,
    const N: usize,
    const TASK: bool,
>(
    row: schedule::Vacancy<'row, stream::Key, I, N>,
    mut vacant: credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
    head: RequestHead<Q>,
    start: body::admit::Start,
    [open_tag, ready_tag]: [Tag; 2],
    ledger: &mut credit::raw::Ledger<'_, O>,
    run: Option<dope::core::driver::schedule::app::Lease<'turn, 'd>>,
    limits: server::Config,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>, rules::RejectPush, E>,
    owner: Owner,
    app: &S,
    storage: A,
    mode: &mut M,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    I: OutputLayout<'d>,
    Q: sark_core::route::Schema<Body = C>,
    C: body::Buffer<'d>,
    O: credit::Origin,
    Route: sark_core::manifold::Route<S, Request = Q>,
    for<'v> Q: sark_core::route::Project<
            'd,
            &'v mut <C as body::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    for<'v> Route: sark_core::manifold::Invoke<
            'd,
            S,
            &'v mut <C as body::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    F: rules::Policy,
    E: event::Evidence,
    M: state::Transitions<Owner>,
    P: Diagnostics<Owner, M, E, TASK>,
    A: sark_core::manifold::task::response::StreamSlot<Route::Stream<'d>>,
    A::Owner: Stored<'d, Owner>,
{
    const {
        assert!(
            size_of::<I>()
                >= size_of::<
                    Buffered<
                        Tag,
                        RequestHead<Q>,
                        body::Body<'d, C, Infallible, Infallible>,
                        Prefix,
                    >,
                >()
        );
        assert!(
            align_of::<I>()
                >= align_of::<
                    Buffered<
                        Tag,
                        RequestHead<Q>,
                        body::Body<'d, C, Infallible, Infallible>,
                        Prefix,
                    >,
                >()
        );
        assert!(
            size_of::<I>()
                >= size_of::<
                    Buffered<
                        Tag,
                        RequestHead<Q>,
                        body::Body<'d, C, Infallible, Infallible, body::admit::Buffered>,
                        Prefix,
                    >,
                >()
        );
        assert!(
            align_of::<I>()
                >= align_of::<
                    Buffered<
                        Tag,
                        RequestHead<Q>,
                        body::Body<'d, C, Infallible, Infallible, body::admit::Buffered>,
                        Prefix,
                    >,
                >()
        );
        assert!(
            size_of::<I>()
                >= size_of::<
                    Buffered<
                        Tag,
                        RequestHead<Q>,
                        body::Body<'d, C, Infallible, Infallible, body::admit::Buffered, C::Parts>,
                        Prefix,
                    >,
                >()
        );
        assert!(
            align_of::<I>()
                >= align_of::<
                    Buffered<
                        Tag,
                        RequestHead<Q>,
                        body::Body<'d, C, Infallible, Infallible, body::admit::Buffered, C::Parts>,
                        Prefix,
                    >,
                >()
        );
        assert!(
            offset_of!(Buffered<Tag,RequestHead<Q>,body::Body<'d,C,Infallible,Infallible,body::admit::Buffered>,Prefix>,body)
                == offset_of!(Buffered<Tag,RequestHead<Q>,body::Body<'d,C,Infallible,Infallible,body::admit::Buffered,C::Parts>,Prefix>,body)
        );
        if TASK {
            assert!(size_of::<Prefix>() == size_of::<server::response::Head<'d>>());
            assert!(align_of::<Prefix>() == align_of::<server::response::Head<'d>>());
            assert!(
                offset_of!(Buffered<Tag,RequestHead<Q>,body::Body<'d,C,Infallible,Infallible>,Prefix>,prefix)
                    == offset_of!(server::response::raw::HeadLayout<'d, I::HeadTag>, head)
            );
        } else {
            assert!(size_of::<Prefix>() == 0);
        }
    }
    let track = match start {
        body::admit::Start::Open(track) => {
            let target = vacant.as_mut_ptr().cast::<Buffered<
                Tag,
                RequestHead<Q>,
                body::Body<'d, C, Infallible, Infallible>,
                Prefix,
            >>();
            let body = body::Body::start(
                unsafe {
                    slot::raw::Vacant::new(
                &mut *core::ptr::addr_of_mut!((*target.as_ptr()).body)
                    .cast::<core::mem::MaybeUninit<body::Body<'d,C,Infallible,Infallible>>>()
            )
                },
                (),
                Default::default(),
                track,
            );
            let body = match body {
                Ok(body) => body,
                Err(never) => match never {},
            };
            drop(body.into_uninit());
            unsafe {
                core::ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
                core::ptr::addr_of_mut!((*target.as_ptr()).tag).write(open_tag);
            }
            drop(vacant);
            drop(unsafe { row.assume_init() });
            drop(run);
            drop(storage);
            return schedule::ControlTurn::idle();
        }
        body::admit::Start::Finished(track) => track,
    };
    let call = identify(owner, row.key());
    let target = vacant.as_mut_ptr().cast::<Buffered<
        Tag,
        RequestHead<Q>,
        body::Body<'d, C, Infallible, Infallible, body::admit::Buffered>,
        Prefix,
    >>();
    let body = body::empty(
        unsafe {
            slot::raw::Vacant::new(
                &mut *core::ptr::addr_of_mut!((*target.as_ptr()).body)
                    .cast::<core::mem::MaybeUninit<
                        body::Body<'d, C, Infallible, Infallible, body::admit::Buffered>,
                    >>(),
            )
        },
        track,
    );
    drop(body.into_uninit());
    let body = unsafe {
        vacant.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
            (*target.as_ptr()).body
        )))
    };
    let mut evidence = mode.body(call);
    let body = body::Body::admit_at(body, ledger, &mut evidence);
    credit::Evidence::build_ready(&mut evidence);
    drop(evidence);
    if connection.output().len() < limits.max_outbound_bytes
        && connection.streams().headers().is_ready()
    {
        if let Some(run) = run {
            state::Transitions::ready(mode, call);
            let _permit = run.commit();
            return unsafe {
                complete_buffered::<I, Q, C, Route, S, _, F, E, Owner, M, P, A, N, false, TASK>(
                    row, head, body, connection, owner, app, storage, mode, report,
                )
            };
        }
    }
    drop(run);
    drop(body.into_uninit());
    let target = target.cast::<Buffered<
        Tag,
        RequestHead<Q>,
        body::Body<'d, C, Infallible, Infallible, body::admit::Buffered, C::Parts>,
        Prefix,
    >>();
    unsafe {
        core::ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
        core::ptr::addr_of_mut!((*target.as_ptr()).tag).write(ready_tag);
    }
    let mut row = unsafe { row.assume_init() };
    row.move_to_back(if connection.output().len() >= limits.max_outbound_bytes {
        o3::depot::array::Index::at::<4>()
    } else {
        o3::depot::array::Index::at::<0>()
    });
    state::Transitions::ready(mode, call);
    drop(storage);
    schedule::ControlTurn::idle()
}

pub unsafe fn begin_buffered<
    'turn,
    'd,
    I,
    Tag: Copy,
    Prefix,
    Q,
    C,
    Route,
    S,
    F,
    E,
    Owner: Copy,
    M,
    P,
    A,
    const N: usize,
    const TASK: bool,
>(
    requests: &mut schedule::Runtime<stream::Key, I, conn::DataBlock, N>,
    account: &mut credit::raw::Account,
    key: stream::Key,
    head: RequestHead<Q>,
    length: Option<usize>,
    max_body: usize,
    boundary: Boundary,
    [open_tag, ready_tag]: [Tag; 2],
    work: dope::core::driver::schedule::app::Work<'turn, 'd>,
    limits: server::Config,
    connection: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        section::rules::RejectPush,
        E,
    >,
    owner: Owner,
    app: &S,
    storage: A,
    mode: &mut M,
    report: &mut P,
) -> Result<ControlFlow<numbers::ErrorCode>, conn::Error>
where
    I: OutputLayout<'d>,
    Q: sark_core::route::Schema<Body = C>,
    C: body::Buffer<'d>,
    Route: sark_core::manifold::Route<S, Request = Q>,
    for<'v> Q: sark_core::route::Project<
            'd,
            &'v mut <C as body::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    for<'v> Route: sark_core::manifold::Invoke<
            'd,
            S,
            &'v mut <C as body::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    F: section::rules::Policy,
    E: event::Evidence,
    M: state::Transitions<Owner>,
    P: Diagnostics<Owner, M, E, TASK>,
    A: sark_core::manifold::task::response::StreamSlot<Route::Stream<'d>>,
    A::Owner: Stored<'d, Owner>,
{
    // An empty original request carrier has no earlier control/data row whose
    // wake or output-capacity release this ingress could overtake. The event
    // permit has already been consumed; this is a separate unused app lease.
    let run = if requests.is_empty() {
        work.lease()
    } else {
        None
    };
    account.scope(|mut ledger| {
        let selected = {
            let requests: &mut schedule::Records<stream::Key, I, N> = requests;
            requests.try_vacant(key, ())
        };
        let mut selected = core::mem::ManuallyDrop::new(selected);
        let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
        let call = identify(owner, key);
        let start = match body::admit::Plan::new(
            <C as body::Buffer<'d>>::INTAKE.retention(),
            max_body,
            body::admit::Length::from_option(length),
        )
        .try_start(limits.max_request_body_bytes, boundary)
        {
            Ok(start) => start,
            Err(error) => {
                if TASK {
                    if matches!(boundary, Boundary::End) {
                        mode.observe(life::Event::InputFinished(call));
                    }
                    drop(head);
                    drop(input);
                } else {
                    drop(input);
                    drop(head);
                }
                return Ok(ControlFlow::Break(payload::Error::Body(error).code()));
            }
        };
        if TASK {
            mode.observe(life::Event::HeadAdmitted(call));
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
        }
        let mut row = match unsafe { input.as_mut_ptr().as_ptr().read() } {
            Ok((row, ())) => row,
            Err(error) => {
                drop(input.into_uninit());
                drop(head);
                return if TASK {
                    Err(incoming_error(error, Ok(())))
                } else {
                    Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm))
                };
            }
        };
        let pointer = row.as_mut_ptr().cast::<core::mem::MaybeUninit<I>>();
        let vacant = unsafe { input.vacate(pointer) };
        let turn = unsafe {
            start_buffered::<I, Tag, Prefix, Q, C, Route, S, F, E, _, Owner, M, P, A, N, TASK>(
                row,
                vacant,
                head,
                start,
                [open_tag, ready_tag],
                &mut ledger,
                run,
                limits,
                connection,
                owner,
                app,
                storage,
                mode,
                report,
            )
        };
        // No selected row or product loan survives this point.
        requests.account(turn);
        Ok(ControlFlow::Continue(()))
    })
}

/// # Safety
/// The single original row has the selected Buffered<Tag,ParsedHead<Q>,B,Prefix>.
/// Prefix is () for Sync or the existing uninitialized disjoint output for TASK.
pub(in crate::server) unsafe fn guard<
    'row,
    'value,
    'd,
    I,
    Q,
    B,
    Prefix,
    Tag: Copy,
    G,
    S,
    O,
    F,
    E,
    Owner: Copy,
    M,
    P,
    const N: usize,
    const TASK: bool,
    const LOCAL: bool,
    const DUPLEX: bool,
>(
    selected: credit::raw::Loan<
        slot::Occupied<'value, schedule::Entry<'row, stream::Key, I, N>>,
        O,
    >,
    method: &sark_http::method::Method,
    app: &S,
    ledger: &mut credit::raw::Ledger<'_, O>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>, rules::RejectPush, E>,
    owner: Owner,
    mode: &mut M,
    report: &mut P,
) -> Result<
    credit::raw::Loan<slot::Occupied<'value, schedule::Entry<'row, stream::Key, I, N>>, O>,
    ControlFlow<numbers::ErrorCode>,
>
where
    I: OutputLayout<'d>,
    Q: sark_core::route::Schema,
    Q::Head: sark_core::request::raw::Read<Q>,
    B: server::response::raw::Guarded,
    G: sark_core::route::guard::Guard<S>,
    O: credit::Origin,
    F: rules::Policy,
    E: event::Evidence,
    M: state::Transitions<Owner>,
    P: Diagnostics<Owner, M, E, TASK>,
{
    let mut root = core::mem::ManuallyDrop::new(selected.into_uninit());
    let mut loan = root.reborrow();
    let metadata = loan
        .as_mut_ptr()
        .cast::<schedule::Entry<'row, stream::Key, I, N>>();
    let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() };
    let (head, body) = if DUPLEX {
        let product = pointer.cast::<server::response::raw::Duplex<'d, Tag, ParsedHead<Q>, B>>();
        unsafe {
            (
                NonNull::new_unchecked(core::ptr::addr_of_mut!((*product.as_ptr()).head)),
                NonNull::new_unchecked(core::ptr::addr_of_mut!((*product.as_ptr()).body)),
            )
        }
    } else {
        let product = pointer.cast::<Buffered<Tag, ParsedHead<Q>, B, Prefix>>();
        unsafe {
            (
                NonNull::new_unchecked(core::ptr::addr_of_mut!((*product.as_ptr()).head)),
                NonNull::new_unchecked(core::ptr::addr_of_mut!((*product.as_ptr()).body)),
            )
        }
    };
    let body = unsafe { loan.project(body).into_slot() };
    let head = unsafe {
        slot::raw::Vacant::new(
            &mut *head
                .as_ptr()
                .cast::<core::mem::MaybeUninit<ParsedHead<Q>>>(),
        )
        .assume_init()
    };
    let mut head = core::mem::ManuallyDrop::new(head);
    let head_pointer = NonNull::from(&mut *head);
    'checked: {
        let borrowed = head.owner().borrow();
        let guarded = sark_core::route::guard::Head::from_parts(
            method,
            borrowed.form(),
            Some(borrowed.path()),
            borrowed.authority(),
        );
        let reply = match G::check::<Infallible>(guarded, app) {
            ControlFlow::Continue(()) => break 'checked,
            ControlFlow::Break(reply) => reply,
        };
        let row = unsafe { metadata.as_ptr().read() };
        return Err(unsafe {
            denied::<_, _, _, _, _, _, _, _, _, _, N, true, TASK, LOCAL>(
                row,
                head_pointer,
                body,
                reply,
                ledger,
                connection,
                owner,
                mode,
                report,
            )
        });
    }
    drop(core::mem::ManuallyDrop::into_inner(head).into_uninit());
    drop(body.into_uninit());
    let mut root = core::mem::ManuallyDrop::into_inner(root);
    let metadata = root
        .as_mut_ptr()
        .cast::<schedule::Entry<'row, stream::Key, I, N>>();
    Ok(unsafe { root.project(metadata) })
}

/// # Safety
/// The two tags name the original Buffered products in this row.
/// Prefix is () or MaybeUninit<Head>; neither contains an initialized value.
unsafe fn initialize_buffered<'row, 'value, 'd, I, Tag: Copy, H, Prefix, C, O, const N: usize>(
    row: schedule::Vacancy<'row, stream::Key, I, N>,
    mut vacant: credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
    head: H,
    start: body::admit::Start,
    [open, finished]: [Tag; 2],
    lane: o3::depot::array::Index<N>,
) where
    C: body::Buffer<'d>,
    O: credit::Origin,
{
    const {
        assert!(
            size_of::<I>()
                >= size_of::<Buffered<Tag, H, body::Body<'d, C, Infallible, Infallible>, Prefix>>()
        );
        assert!(
            align_of::<I>()
                >= align_of::<Buffered<Tag, H, body::Body<'d, C, Infallible, Infallible>, Prefix>>(
                )
        );
        assert!(
            size_of::<I>()
                >= size_of::<
                    Buffered<
                        Tag,
                        H,
                        body::Body<'d, C, Infallible, Infallible, body::admit::Buffered>,
                        Prefix,
                    >,
                >()
        );
        assert!(
            align_of::<I>()
                >= align_of::<
                    Buffered<
                        Tag,
                        H,
                        body::Body<'d, C, Infallible, Infallible, body::admit::Buffered>,
                        Prefix,
                    >,
                >()
        );
    }
    match start {
        body::admit::Start::Open(track) => {
            let target = vacant.as_mut_ptr().cast::<Buffered<
                Tag,
                H,
                body::Body<'d, C, Infallible, Infallible>,
                Prefix,
            >>();
            let body = body::Body::start(
                unsafe {
                    slot::raw::Vacant::new(
                &mut *core::ptr::addr_of_mut!((*target.as_ptr()).body)
                    .cast::<core::mem::MaybeUninit<body::Body<'d,C,Infallible,Infallible>>>()
            )
                },
                (),
                Default::default(),
                track,
            );
            let body = match body {
                Ok(body) => body,
                Err(never) => match never {},
            };
            drop(body.into_uninit());
            unsafe {
                core::ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
                core::ptr::addr_of_mut!((*target.as_ptr()).tag).write(open);
            }
        }
        body::admit::Start::Finished(track) => {
            let target = vacant.as_mut_ptr().cast::<Buffered<
                Tag,
                H,
                body::Body<'d, C, Infallible, Infallible, body::admit::Buffered>,
                Prefix,
            >>();
            let body = body::empty(
                unsafe {
                    slot::raw::Vacant::new(
                        &mut *core::ptr::addr_of_mut!((*target.as_ptr()).body)
                            .cast::<core::mem::MaybeUninit<
                            body::Body<'d, C, Infallible, Infallible, body::admit::Buffered>,
                        >>(),
                    )
                },
                track,
            );
            drop(body.into_uninit());
            unsafe {
                core::ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
                core::ptr::addr_of_mut!((*target.as_ptr()).tag).write(finished);
            }
        }
    }
    drop(vacant);
    unsafe { row.assume_init() }.move_to_back(lane);
}

unsafe fn initial_guard<
    'row,
    'value,
    'd,
    I,
    Q,
    G,
    S,
    O,
    F,
    E,
    Owner: Copy,
    M,
    P,
    const N: usize,
    const TASK: bool,
>(
    row: schedule::Vacancy<'row, stream::Key, I, N>,
    vacant: credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
    head: ParsedHead<Q>,
    method: &sark_http::method::Method,
    app: &S,
    ledger: &mut credit::raw::Ledger<'_, O>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>, rules::RejectPush, E>,
    owner: Owner,
    mode: &mut M,
    report: &mut P,
) -> Result<
    (
        schedule::Vacancy<'row, stream::Key, I, N>,
        credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
        RequestHead<Q>,
    ),
    ControlFlow<numbers::ErrorCode>,
>
where
    I: OutputLayout<'d>,
    Q: sark_core::route::Schema,
    Q::Head: sark_core::request::raw::Read<Q>,
    G: sark_core::route::guard::Guard<S>,
    O: credit::Origin,
    F: rules::Policy,
    E: event::Evidence,
    M: state::Transitions<Owner>,
    P: Diagnostics<Owner, M, E, TASK>,
{
    let mut head = core::mem::ManuallyDrop::new(head);
    let head_pointer = NonNull::from(&mut *head);
    'checked: {
        let borrowed = head.owner().borrow();
        let check = sark_core::route::guard::Head::from_parts(
            method,
            borrowed.form(),
            Some(borrowed.path()),
            borrowed.authority(),
        );
        let reply = match G::check::<Infallible>(check, app) {
            ControlFlow::Continue(()) => break 'checked,
            ControlFlow::Break(reply) => reply,
        };
        let mut vacant = core::mem::ManuallyDrop::new(vacant);
        let mut loan = vacant.reborrow();
        let unit = loan.as_mut_ptr().cast::<()>();
        let body = unsafe { loan.project(unit).into_slot() };
        return Err(unsafe {
            denied::<_, _, _, _, _, _, _, _, _, _, N, false, TASK, false>(
                row,
                head_pointer,
                body,
                reply,
                ledger,
                connection,
                owner,
                mode,
                report,
            )
        });
    }
    let head = core::mem::ManuallyDrop::into_inner(head);
    let head = <Q::Head as sark_core::request::raw::Read<Q>>::project(head);
    Ok((row, vacant, head))
}

unsafe fn project_request<'row, 'value, 'd, I, Q, B, Prefix, Tag: Copy, O, const N: usize>(
    mut selected: credit::raw::Loan<
        slot::Occupied<'value, schedule::Entry<'row, stream::Key, I, N>>,
        O,
    >,
    next: Tag,
) -> credit::raw::Loan<slot::Occupied<'value, schedule::Entry<'row, stream::Key, I, N>>, O>
where
    Q: sark_core::route::Schema,
    Q::Head: sark_core::request::raw::Read<Q>,
    O: credit::Origin,
{
    const {
        assert!(size_of::<I>() >= size_of::<Buffered<Tag, RequestHead<Q>, B, Prefix>>());
        assert!(align_of::<I>() >= align_of::<Buffered<Tag, RequestHead<Q>, B, Prefix>>());
        assert!(
            offset_of!(Buffered<Tag,ParsedHead<Q>,B,Prefix>,prefix)
                == offset_of!(Buffered<Tag,RequestHead<Q>,B,Prefix>,prefix)
        );
    }
    let metadata = selected.as_mut_ptr();
    let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() };
    let old = pointer.cast::<Buffered<Tag, ParsedHead<Q>, B, Prefix>>();
    let target = pointer.cast::<Buffered<Tag, RequestHead<Q>, B, Prefix>>();
    let head = unsafe { core::ptr::addr_of!((*old.as_ptr()).head).read() };
    let head = <Q::Head as sark_core::request::raw::Read<Q>>::project(head);
    unsafe {
        core::ptr::copy(
            core::ptr::addr_of!((*old.as_ptr()).body),
            core::ptr::addr_of_mut!((*target.as_ptr()).body),
            1,
        );
        core::ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
        core::ptr::addr_of_mut!((*target.as_ptr()).tag).write(next);
    }
    selected
}

pub unsafe fn begin_guarded<
    'turn,
    'd,
    I,
    Tag: Copy,
    Prefix,
    Q,
    C,
    Route,
    G,
    S,
    F,
    E,
    Owner: Copy,
    M,
    P,
    A,
    const N: usize,
    const TASK: bool,
>(
    requests: &mut schedule::Runtime<stream::Key, I, conn::DataBlock, N>,
    account: &mut credit::raw::Account,
    key: stream::Key,
    head: ParsedHead<Q>,
    method: &sark_http::method::Method,
    length: Option<usize>,
    max_body: usize,
    boundary: Boundary,
    [open_tag, ready_tag]: [Tag; 2],
    [guard_open, guard_finished]: [Tag; 2],
    work: dope::core::driver::schedule::app::Work<'turn, 'd>,
    limits: server::Config,
    connection: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        section::rules::RejectPush,
        E,
    >,
    owner: Owner,
    app: &S,
    storage: A,
    mode: &mut M,
    report: &mut P,
) -> Result<ControlFlow<numbers::ErrorCode>, conn::Error>
where
    I: OutputLayout<'d>,
    Q: sark_core::route::Schema<Body = C>,
    C: body::Buffer<'d>,
    Route: sark_core::manifold::Route<S, Request = Q>,
    for<'v> Q: sark_core::route::Project<
            'd,
            &'v mut <C as body::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    for<'v> Route: sark_core::manifold::Invoke<
            'd,
            S,
            &'v mut <C as body::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    F: section::rules::Policy,
    E: event::Evidence,
    M: state::Transitions<Owner>,
    P: Diagnostics<Owner, M, E, TASK>,
    G: sark_core::route::guard::Guard<S>,
    Q::Head: sark_core::request::raw::Read<Q>,
    A: sark_core::manifold::task::response::StreamSlot<Route::Stream<'d>>,
    A::Owner: Stored<'d, Owner>,
{
    let run = if requests.is_empty() {
        work.lease()
    } else {
        None
    };
    account.scope(|mut ledger| {
        let selected = {
            let requests: &mut schedule::Records<stream::Key, I, N> = requests;
            requests.try_vacant(key, ())
        };
        let mut selected = core::mem::ManuallyDrop::new(selected);
        let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
        let call = identify(owner, key);
        let start = match body::admit::Plan::new(
            <C as body::Buffer<'d>>::INTAKE.retention(),
            max_body,
            body::admit::Length::from_option(length),
        )
        .try_start(limits.max_request_body_bytes, boundary)
        {
            Ok(start) => start,
            Err(error) => {
                if TASK && matches!(boundary, Boundary::End) {
                    mode.observe(life::Event::InputFinished(call));
                }
                let code = payload::Error::Body(error).code();
                if TASK {
                    drop(head);
                    drop(input);
                } else {
                    drop(input);
                    drop(head);
                }
                return Ok(ControlFlow::Break(code));
            }
        };
        if TASK {
            mode.observe(life::Event::HeadAdmitted(call));
        }
        if TASK && matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(call));
        }
        let headers_ready = connection.output().len() < limits.max_outbound_bytes
            && connection.streams().headers().is_ready();
        let mut row = match unsafe { input.as_mut_ptr().as_ptr().read() } {
            Ok((row, ())) => row,
            Err(error) => {
                // The failed Records result contains only its key, scalar cause
                // and unit value; no allocated row or credited body is retained.
                drop(input.into_uninit());
                if !TASK && headers_ready {
                    // This failed reservation owns no row or credit. Sync's original
                    // guard may still complete an unretained denial response.
                    drop(error);
                    let mut head = core::mem::ManuallyDrop::new(head);
                    let pointer = NonNull::from(&mut *head);
                    'checked: {
                        let borrowed = head.owner().borrow();
                        let check = sark_core::route::guard::Head::from_parts(
                            method,
                            borrowed.form(),
                            Some(borrowed.path()),
                            borrowed.authority(),
                        );
                        let reply = match G::check::<Infallible>(check, app) {
                            ControlFlow::Continue(()) => break 'checked,
                            ControlFlow::Break(reply) => reply,
                        };
                        return Ok(unsafe {
                            denied_unretained::<_, _, _, _, Owner, M, P, TASK>(
                                pointer, reply, connection, key, owner, mode, report,
                            )
                        });
                    }
                    let head = core::mem::ManuallyDrop::into_inner(head);
                    drop(<Q::Head as sark_core::request::raw::Read<Q>>::project(head));
                    return Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm));
                }
                drop(head);
                return if headers_ready || !TASK {
                    Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm))
                } else {
                    Err(incoming_error(error, Ok(())))
                };
            }
        };
        let target = row.as_mut_ptr().cast::<core::mem::MaybeUninit<I>>();
        let vacant = unsafe { input.vacate(target) };
        if !headers_ready {
            unsafe {
                initialize_buffered::<I, Tag, ParsedHead<Q>, Prefix, C, _, N>(
                    row,
                    vacant,
                    head,
                    start,
                    [guard_open, guard_finished],
                    if TASK {
                        o3::depot::array::Index::at::<8>()
                    } else {
                        o3::depot::array::Index::at::<4>()
                    },
                )
            };
            return Ok(ControlFlow::Continue(()));
        }
        let (row, vacant, head) = match unsafe {
            initial_guard::<I, Q, G, S, _, F, E, Owner, M, P, N, TASK>(
                row,
                vacant,
                head,
                method,
                app,
                &mut ledger,
                connection,
                owner,
                mode,
                report,
            )
        } {
            Ok(request) => request,
            Err(control) => return Ok(control),
        };
        let turn = unsafe {
            start_buffered::<I, Tag, Prefix, Q, C, Route, S, F, E, _, Owner, M, P, A, N, TASK>(
                row,
                vacant,
                head,
                start,
                [open_tag, ready_tag],
                &mut ledger,
                run,
                limits,
                connection,
                owner,
                app,
                storage,
                mode,
                report,
            )
        };
        requests.account(turn);
        Ok(ControlFlow::Continue(()))
    })
}

pub unsafe fn guard_buffered_open<
    'row,
    'value,
    'd,
    I,
    Q,
    C,
    G,
    S,
    Tag: Copy,
    Prefix,
    O,
    F,
    E,
    Owner: Copy,
    M,
    P,
    const N: usize,
    const TASK: bool,
    const LOCAL: bool,
>(
    selected: credit::raw::Loan<
        slot::Occupied<'value, schedule::Entry<'row, stream::Key, I, N>>,
        O,
    >,
    method: &sark_http::method::Method,
    next: Tag,
    app: &S,
    ledger: &mut credit::raw::Ledger<'_, O>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>, rules::RejectPush, E>,
    owner: Owner,
    limits: server::Config,
    mode: &mut M,
    report: &mut P,
) -> ControlFlow<numbers::ErrorCode>
where
    I: OutputLayout<'d>,
    Q: sark_core::route::Schema<Body = C>,
    Q::Head: sark_core::request::raw::Read<Q>,
    C: body::Buffer<'d>,
    G: sark_core::route::guard::Guard<S>,
    O: credit::Origin,
    F: rules::Policy,
    E: event::Evidence,
    M: state::Transitions<Owner>,
    P: Diagnostics<Owner, M, E, TASK>,
{
    if connection.output().len() >= limits.max_outbound_bytes
        || !connection.streams().headers().is_ready()
    {
        let mut metadata = core::mem::ManuallyDrop::new(selected.into_uninit());
        let mut row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
        row.move_to_back(o3::depot::array::Index::at::<4>());
        return ControlFlow::Continue(());
    }
    let selected = match unsafe {
        guard::<
            I,
            Q,
            body::Body<'d, C, Infallible, Infallible>,
            Prefix,
            Tag,
            G,
            S,
            O,
            F,
            E,
            Owner,
            M,
            P,
            N,
            TASK,
            LOCAL,
            false,
        >(
            selected, method, app, ledger, connection, owner, mode, report,
        )
    } {
        Ok(selected) => selected,
        Err(control) => return control,
    };
    let selected = unsafe {
        project_request::<I, Q, body::Body<'d, C, Infallible, Infallible>, Prefix, Tag, O, N>(
            selected, next,
        )
    };
    drop(selected.into_uninit());
    ControlFlow::Continue(())
}

pub unsafe fn guard_buffered_finished<
    'row,
    'value,
    'd,
    I,
    Q,
    C,
    G,
    S,
    Tag: Copy,
    O,
    F,
    Owner: Copy,
    M,
    P,
>(
    selected: credit::raw::Loan<
        slot::Occupied<'value, schedule::Entry<'row, stream::Key, I, 9>>,
        O,
    >,
    method: &sark_http::method::Method,
    ready: Tag,
    app: &S,
    ledger: &mut credit::raw::Ledger<'_, O>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Owner,
    limits: server::Config,
    mode: &mut M,
    report: &mut P,
) -> (
    ControlFlow<numbers::ErrorCode>,
    schedule::ControlTurn<conn::DataBlock>,
)
where
    I: OutputLayout<'d>,
    Q: sark_core::route::Schema<Body = C>,
    Q::Head: sark_core::request::raw::Read<Q>,
    C: body::Buffer<'d>,
    G: sark_core::route::guard::Guard<S>,
    O: credit::Origin,
    F: rules::Policy,
    M: state::Transitions<Owner>,
    P: server::app::Response<Owner>,
{
    let selected = match unsafe {
        guard::<
            I,
            Q,
            body::Body<'d, C, Infallible, Infallible, body::admit::Buffered>,
            core::mem::MaybeUninit<server::response::Head<'d>>,
            Tag,
            G,
            S,
            O,
            F,
            event::Retirement,
            Owner,
            M,
            P,
            9,
            true,
            false,
            false,
        >(
            selected, method, app, ledger, connection, owner, mode, report,
        )
    } {
        Ok(selected) => selected,
        Err(control) => return (control, schedule::ControlTurn::idle()),
    };
    let mut selected = unsafe {
        project_request::<
            I,
            Q,
            body::Body<'d, C, Infallible, Infallible, body::admit::Buffered>,
            core::mem::MaybeUninit<server::response::Head<'d>>,
            Tag,
            O,
            9,
        >(selected, ready)
    };
    let metadata = selected.as_mut_ptr();
    let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() }.cast::<Buffered<
        Tag,
        RequestHead<Q>,
        body::Body<'d, C, Infallible, Infallible, body::admit::Buffered>,
        core::mem::MaybeUninit<server::response::Head<'d>>,
    >>();
    let body = unsafe {
        selected.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
            (*pointer.as_ptr()).body
        )))
    };
    let mut row = unsafe { metadata.as_ptr().read() };
    let call = identify(owner, row.key());
    let mut evidence = mode.body(call);
    let body = body::Body::admit_at(body, ledger, &mut evidence);
    drop(evidence);
    drop(body.into_uninit());
    row.move_to_back(if connection.output().len() >= limits.max_outbound_bytes {
        o3::depot::array::Index::at::<4>()
    } else {
        o3::depot::array::Index::at::<0>()
    });
    state::Transitions::ready(mode, call);
    (ControlFlow::Continue(()), schedule::ControlTurn::idle())
}

pub unsafe fn guarded_ready<
    'row,
    'value,
    'd,
    I,
    Tag: Copy,
    Q,
    C,
    G,
    Route,
    S,
    F,
    E,
    O,
    Owner: Copy,
    P,
>(
    selected: credit::raw::Loan<slot::Occupied<'value, schedule::Entry<'row, stream::Key, I>>, O>,
    method: &sark_http::method::Method,
    ready: Tag,
    ledger: &mut credit::raw::Ledger<'_, O>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>, rules::RejectPush, E>,
    limits: server::Config,
    app: &S,
    owner: Owner,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock>
where
    I: OutputLayout<'d>,
    Q: sark_core::route::Schema<Body = C>,
    Q::Head: sark_core::request::raw::Read<Q>,
    C: body::Buffer<'d>,
    G: sark_core::route::guard::Guard<S>,
    O: credit::Origin,
    F: rules::Policy,
    E: event::Evidence,
    P: server::app::Diagnostic<Infallible, Owner>,
    Route: sark_core::manifold::Route<
            S,
            Request = Q,
            Kind = sark_http::payload::response::dispatch::Sync,
            Stream<'d> = sark_http::payload::response::dispatch::Never,
        >,
    for<'v> Q: sark_core::route::Project<
            'd,
            &'v mut <C as body::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    for<'v> Route: sark_core::manifold::Invoke<
            'd,
            S,
            &'v mut <C as body::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
{
    if connection.output().len() >= limits.max_outbound_bytes
        || !connection.streams().headers().is_ready()
    {
        let mut metadata = core::mem::ManuallyDrop::new(selected.into_uninit());
        let row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
        return schedule::ControlTurn::blocked(conn::DataBlock::Egress).apply(row);
    }
    let key = selected.get().key();
    let selected = match unsafe {
        guard::<
            I,
            Q,
            body::Body<'d, C, Infallible, Infallible, body::admit::Buffered>,
            (),
            Tag,
            G,
            S,
            O,
            F,
            E,
            Owner,
            _,
            P,
            7,
            false,
            true,
            false,
        >(
            selected,
            method,
            app,
            ledger,
            connection,
            owner,
            &mut life::mode::Disabled,
            report,
        )
    } {
        Ok(selected) => selected,
        Err(control) => {
            if let ControlFlow::Break(code) = control {
                connection.streams().cancel(key, code);
            }
            return schedule::ControlTurn::idle();
        }
    };
    let mut selected = unsafe {
        project_request::<
            I,
            Q,
            body::Body<'d, C, Infallible, Infallible, body::admit::Buffered>,
            (),
            Tag,
            O,
            7,
        >(selected, ready)
    };
    let metadata = selected.as_mut_ptr();
    let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() }.cast::<Buffered<
        Tag,
        RequestHead<Q>,
        body::Body<'d, C, Infallible, Infallible, body::admit::Buffered>,
    >>();
    let body = unsafe {
        selected.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
            (*pointer.as_ptr()).body
        )))
    };
    let row = unsafe { metadata.as_ptr().read() };
    let body = body::Body::admit_at(body, ledger, &mut credit::Disabled::new());
    let head = unsafe { core::ptr::addr_of!((*pointer.as_ptr()).head).read() };
    unsafe {
        complete_buffered::<I, Q, C, Route, S, _, F, E, Owner, _, P, (), 7, true, false>(
            row,
            head,
            body,
            connection,
            owner,
            app,
            (),
            &mut life::mode::Disabled,
            report,
        )
    }
}

unsafe fn admit_task<
    'row,
    'task,
    'brand,
    'env,
    'd,
    ID,
    I,
    Request,
    Flat,
    Case,
    Future,
    S,
    K,
    F,
    M,
    const TOTAL: usize,
    const INDEX: usize,
    const QUOTA: usize,
    const LIVE: bool,
>(
    row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    request: Request,
    id: sark_http::request::Id<'d>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Id<'d, ID>,
    parent: ready::Target<'d>,
    registry: &mut registry::Table,
    index: &mut registry::Index<fixed::Id<'brand, 'd, ID>>,
    tasks: pin::Pin<
        &'task mut dope::core::executor::task::storage::scope::Scope<
            'brand,
            fixed::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
        >,
    >,
    quotas: &mut [u32; TOTAL],
    tag: Case,
    maker: &K,
    app: &&'env S,
    timer: &dope::core::driver::schedule::clock::timer::Timer<'d>,
    mode: &mut M,
) -> schedule::ControlTurn<conn::DataBlock>
where
    'd: 'env,
    ID: Identity + 'd,
    Flat: sark_core::manifold::task::Storage<'d, Quotas = [u32; TOTAL]>,
    Case: Copy
        + fixed::selected::Variant<Flat, Value = sark_core::manifold::task::Future<'d, Case, Future>>,
    Future: dope::core::executor::task::Fiber<'d>,
    K: Copy
        + FnOnce(
            (
                Request,
                &'env S,
                dope::core::driver::schedule::clock::timer::Timer<'d>,
            ),
        ) -> Future,
    F: section::rules::Policy,
    M: state::Transitions<Id<'d, ID>>,
{
    const {
        assert!(QUOTA <= 1);
        assert!(QUOTA == 0 || INDEX < TOTAL);
    }
    let key = row.key();
    let call = identify(owner, key);
    state::Transitions::started(mode, call);
    let registered = match registry.vacant(index, key) {
        Ok(registered) => registered,
        Err(error) => {
            reset_task::<ID, Flat, _, _>(
                connection,
                owner,
                key,
                error.code(),
                registry,
                index,
                tasks,
                quotas,
                mode,
            );
            drop(request);
            drop(row.into_uninit());
            return schedule::ControlTurn::idle();
        }
    };
    let result = 'admit: {
        if QUOTA != 0 && quotas[INDEX] == 0 {
            drop(request);
            drop(registered);
            break 'admit Err(sark_core::manifold::task::Error::Admission(
                fixed::queue::Error::Task(ready::task::Error::Capacity {
                    requested: core::num::NonZero::<usize>::MIN,
                    available: 0,
                }),
            ));
        }
        let admission = match tasks
            .scope()
            .into_admission(ready::task::owner::Owner::from(owner), parent.into())
        {
            Ok(admission) => admission,
            Err(error) => {
                drop(request);
                drop(registered);
                break 'admit Err(sark_core::manifold::task::Error::Admission(error));
            }
        };
        let target = registered.target();
        let future = (*maker)((request, *app, *timer));
        let (id, state) = admission.install::<Case>(
            sark_core::manifold::task::Future { tag, future, id },
            target,
        );
        o3::mem::Return::return_item(state, ());
        if QUOTA != 0 {
            quotas[INDEX] -= 1;
        }
        drop(registered.insert(id));
        break 'admit Ok(());
    };
    match result {
        Ok(()) => {
            mode.observe(life::Event::TaskAdmitted(call));
            // The final pinned task is already on its original ready queue.
            // Its first poll remains after this turn's existing Book work.
            drop(row.into_uninit());
            schedule::ControlTurn::idle()
        }
        Err(error) => {
            let code = reject_code(error.rejection());
            // The uninserted registry vacancy was returned above. There is no
            // admitted task at this exact key to cancel on these two failure arms.
            reject::<_, _, _, _, true>(connection, call, code, mode);
            drop(row.into_uninit());
            schedule::ControlTurn::idle()
        }
    }
}

fn reset_task<'brand, 'd, ID, Flat, F, M>(
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Id<'d, ID>,
    key: stream::Key,
    code: numbers::ErrorCode,
    registry: &mut registry::Table,
    index: &mut registry::Index<fixed::Id<'brand, 'd, ID>>,
    tasks: pin::Pin<
        &mut dope::core::executor::task::storage::scope::Scope<
            'brand,
            fixed::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
        >,
    >,
    quotas: &mut Flat::Quotas,
    mode: &mut M,
) where
    ID: Identity + 'd,
    F: section::rules::Policy,
    Flat: sark_core::manifold::task::Storage<'d>,
    M: state::Transitions<Id<'d, ID>>,
{
    let call = identify(owner, key);
    server::response::raw::retire::<_, _, _, _, true, false>(connection, owner, key, mode, code);
    if let Some(task) = registry.take_stream(index, key) {
        if unsafe { cancel::<ID, Flat>(tasks, quotas, task) } {
            mode.observe(life::Event::TaskCancelled(call));
        }
    }
    call.retire(mode, life::Outcome::Rejected);
}

unsafe fn release_request<'row, 'value, 'd, I, B, O, Owner: Copy, M, const LIVE: bool>(
    row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    value: credit::raw::Loan<slot::Occupied<'value, B>, O>,
    ledger: &mut credit::raw::Ledger<'_, O>,
    owner: Owner,
    mode: &mut M,
) -> Result<(), credit::Error>
where
    B: body::Release,
    O: credit::Origin,
    M: state::Transitions<Owner>,
{
    let call = identify(owner, row.key());
    let vacant = row.into_uninit();
    let result = B::release(value).try_abandon(ledger, &mut mode.body(call));
    drop(vacant);
    result
}

pub unsafe fn task_finished<
    'row,
    'value,
    'task,
    'brand,
    'env,
    'd,
    ID,
    I,
    Q,
    C,
    Tag: Copy,
    O,
    Flat,
    Case,
    Future,
    S,
    K,
    F,
    M,
    const TOTAL: usize,
    const INDEX: usize,
    const QUOTA: usize,
    const LIVE: bool,
>(
    row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    mut value: credit::raw::Loan<
        slot::Occupied<'value, TaskProduct<'d, Tag, Q, body::admit::Finished>>,
        O,
    >,
    ledger: &mut credit::raw::Ledger<'_, O>,
    budget: core::num::NonZero<usize>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Id<'d, ID>,
    parent: ready::Target<'d>,
    registry: &mut registry::Table,
    index: &mut registry::Index<fixed::Id<'brand, 'd, ID>>,
    tasks: pin::Pin<
        &'task mut dope::core::executor::task::storage::scope::Scope<
            'brand,
            fixed::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
        >,
    >,
    quotas: &mut [u32; TOTAL],
    tag: Case,
    maker: &K,
    app: &&'env S,
    timer: &dope::core::driver::schedule::clock::timer::Timer<'d>,
    mode: &mut M,
) -> schedule::ControlTurn<conn::DataBlock>
where
    'd: 'env,
    ID: Identity + 'd,
    O: credit::Origin,
    Q: sark_core::route::Own<'d, Infallible, Infallible, Codec = C>,
    C: body::Codec<'d>,
    Flat: sark_core::manifold::task::Storage<'d, Quotas = [u32; TOTAL]>,
    Case: Copy
        + fixed::selected::Variant<Flat, Value = sark_core::manifold::task::Future<'d, Case, Future>>,
    Future: dope::core::executor::task::Fiber<'d>,
    K: Copy
        + FnOnce(
            (
                Q::Ready,
                &'env S,
                dope::core::driver::schedule::clock::timer::Timer<'d>,
            ),
        ) -> Future,
    F: section::rules::Policy,
    M: state::Transitions<Id<'d, ID>>,
{
    const {
        assert!(QUOTA <= 1);
    }
    let key = row.key();
    let call = identify(owner, key);
    let mut evidence = mode.body(call);
    let mut borrowed = value.reborrow();
    let product = borrowed.as_mut_ptr();
    let receiver = unsafe {
        borrowed.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
            (*product.as_ptr()).body
        )))
    };
    let part = match body::Body::step_finished(receiver, ledger, &mut evidence, budget) {
        core::task::Poll::Pending => {
            drop(evidence);
            drop(value.into_uninit());
            let mut row = unsafe { row.assume_init() };
            row.move_to_back(o3::depot::array::Index::at::<7>());
            return schedule::ControlTurn::idle();
        }
        core::task::Poll::Ready(Err(error)) => {
            drop(evidence);
            M::diagnostic(mode, &error);
            let code = reject_code(C::reject(&error));
            let code = match unsafe { release_request(row, value, ledger, owner, mode) } {
                Ok(()) => code,
                Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
            };
            reset_task::<ID, Flat, _, _>(
                connection, owner, key, code, registry, index, tasks, quotas, mode,
            );
            drop(error);
            return schedule::ControlTurn::idle();
        }
        core::task::Poll::Ready(Ok(part)) => part,
    };
    let mut vacant = value.into_uninit();
    let pointer = vacant
        .as_mut_ptr()
        .cast::<TaskProduct<'d, Tag, Q, body::admit::Finished>>();
    let id = unsafe { core::ptr::addr_of!((*pointer.as_ptr()).prefix).read() };
    let fields = unsafe { core::ptr::addr_of!((*pointer.as_ptr()).head).read() };
    let receiver = unsafe {
        vacant.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
            (*pointer.as_ptr()).body
        )))
    };
    let request = body::Body::request::<Q, _, _>(receiver, part, fields, id, ledger, &mut evidence);
    drop(evidence);
    unsafe {
        admit_task::<ID, I, _, Flat, Case, Future, S, K, F, M, TOTAL, INDEX, QUOTA, LIVE>(
            row, request, id, connection, owner, parent, registry, index, tasks, quotas, tag,
            maker, app, timer, mode,
        )
    }
}

unsafe fn task_open_result<'row, 'value, 'brand, 'd, ID, I, Flat, C, B, O, F, M, const LIVE: bool>(
    row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    value: credit::raw::Loan<slot::Occupied<'value, B>, O>,
    progress: core::task::Poll<Result<(), C::Error>>,
    ledger: &mut credit::raw::Ledger<'_, O>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Id<'d, ID>,
    registry: &mut registry::Table,
    index: &mut registry::Index<fixed::Id<'brand, 'd, ID>>,
    tasks: pin::Pin<
        &mut dope::core::executor::task::storage::scope::Scope<
            'brand,
            fixed::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
        >,
    >,
    quotas: &mut Flat::Quotas,
    mode: &mut M,
) where
    ID: Identity + 'd,
    O: credit::Origin,
    B: body::Release,
    C: body::Codec<'d>,
    F: section::rules::Policy,
    Flat: sark_core::manifold::task::Storage<'d>,
    M: state::Transitions<Id<'d, ID>>,
{
    match progress {
        core::task::Poll::Pending => {
            drop(value.into_uninit());
            let mut row = unsafe { row.assume_init() };
            row.move_to_back(o3::depot::array::Index::at::<7>());
        }
        core::task::Poll::Ready(Ok(())) => {
            drop(value.into_uninit());
            unsafe { row.assume_init() }.unlink::<false>();
        }
        core::task::Poll::Ready(Err(error)) => {
            let key = row.key();
            M::diagnostic(mode, &error);
            let code = reject_code(C::reject(&error));
            let code = match unsafe { release_request(row, value, ledger, owner, mode) } {
                Ok(()) => code,
                Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
            };
            reset_task::<ID, Flat, _, _>(
                connection, owner, key, code, registry, index, tasks, quotas, mode,
            );
            drop(error);
        }
    }
}

pub unsafe fn task_open<
    'row,
    'value,
    'brand,
    'd,
    ID,
    I,
    Flat,
    Q,
    C,
    Tag: Copy,
    O,
    F,
    M,
    const LIVE: bool,
>(
    row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    mut value: credit::raw::Loan<
        slot::Occupied<'value, TaskProduct<'d, Tag, Q, body::admit::Open>>,
        O,
    >,
    ledger: &mut credit::raw::Ledger<'_, O>,
    budget: core::num::NonZero<usize>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Id<'d, ID>,
    registry: &mut registry::Table,
    index: &mut registry::Index<fixed::Id<'brand, 'd, ID>>,
    tasks: pin::Pin<
        &mut dope::core::executor::task::storage::scope::Scope<
            'brand,
            fixed::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
        >,
    >,
    quotas: &mut Flat::Quotas,
    mode: &mut M,
) where
    ID: Identity + 'd,
    O: credit::Origin,
    Q: sark_core::route::Own<'d, Infallible, Infallible, Codec = C>,
    C: body::Codec<'d>,
    F: section::rules::Policy,
    Flat: sark_core::manifold::task::Storage<'d>,
    M: state::Transitions<Id<'d, ID>>,
{
    let call = identify(owner, row.key());
    let progress = {
        let mut evidence = mode.body(call);
        let mut borrowed = value.reborrow();
        let product = borrowed.as_mut_ptr();
        body::Body::step_open(
            unsafe {
                borrowed.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
                    (*product.as_ptr()).body
                )))
            },
            ledger,
            &mut evidence,
            budget,
        )
    };
    unsafe {
        task_open_result::<ID, I, Flat, C, _, _, _, _, LIVE>(
            row, value, progress, ledger, connection, owner, registry, index, tasks, quotas, mode,
        )
    };
}

pub unsafe fn task_receive<
    'row,
    'value,
    'task,
    'brand,
    'env,
    'd,
    ID,
    I,
    Q,
    C,
    Tag: Copy,
    O,
    Flat,
    Case,
    Future,
    S,
    K,
    F,
    M,
    const TOTAL: usize,
    const INDEX: usize,
    const QUOTA: usize,
    const LIVE: bool,
    const DATA: usize,
>(
    mut row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    mut value: credit::raw::Loan<
        slot::Occupied<'value, TaskProduct<'d, Tag, Q, body::admit::Open>>,
        O,
    >,
    finished_tag: Tag,
    data: [event::DataPayload<'d>; DATA],
    boundary: Boundary,
    ledger: &mut credit::raw::Ledger<'_, O>,
    budget: core::num::NonZero<usize>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Id<'d, ID>,
    parent: ready::Target<'d>,
    registry: &mut registry::Table,
    index: &mut registry::Index<fixed::Id<'brand, 'd, ID>>,
    tasks: pin::Pin<
        &'task mut dope::core::executor::task::storage::scope::Scope<
            'brand,
            fixed::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
        >,
    >,
    quotas: &mut [u32; TOTAL],
    tag: Case,
    maker: &K,
    app: &&'env S,
    timer: &dope::core::driver::schedule::clock::timer::Timer<'d>,
    mode: &mut M,
    limits: server::Config,
) -> schedule::ControlTurn<conn::DataBlock>
where
    'd: 'env,
    ID: Identity + 'd,
    O: credit::Origin,
    Q: sark_core::route::Own<'d, Infallible, Infallible, Codec = C>,
    C: body::Codec<'d>,
    Flat: sark_core::manifold::task::Storage<'d, Quotas = [u32; TOTAL]>,
    Case: Copy
        + fixed::selected::Variant<Flat, Value = sark_core::manifold::task::Future<'d, Case, Future>>,
    Future: dope::core::executor::task::Fiber<'d>,
    K: Copy
        + FnOnce(
            (
                Q::Ready,
                &'env S,
                dope::core::driver::schedule::clock::timer::Timer<'d>,
            ),
        ) -> Future,
    F: section::rules::Policy,
    M: state::Transitions<Id<'d, ID>>,
{
    const {
        assert!(DATA <= 1);
        assert!(
            core::mem::offset_of!(TaskProduct<'d, Tag, Q, body::admit::Open>, body)
                == core::mem::offset_of!(TaskProduct<'d, Tag, Q, body::admit::Finished>, body)
        );
        assert!(size_of::<I>() >= size_of::<TaskProduct<'d, Tag, Q, body::admit::Finished>>());
        assert!(align_of::<I>() >= align_of::<TaskProduct<'d, Tag, Q, body::admit::Finished>>());
    }
    let key = row.key();
    let call = identify(owner, key);
    if DATA != 0 {
        state::Transitions::progress(mode, call);
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(call));
        }
    }
    let mut evidence = mode.body(call);
    for data in data {
        let (source, permit) = data.into_parts();
        let max = value.get().body.max_body();
        let mut borrowed = value.reborrow();
        let product = borrowed.as_mut_ptr();
        let result = unsafe {
            body::Body::push_fixed(
                &mut borrowed.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
                    (*product.as_ptr()).body
                ))),
                ledger,
                &mut evidence,
                source,
                connection.ingress_root(),
                limits.request(max),
                limits.connection(),
            )
        };
        match result {
            Ok(()) => drop(permit),
            Err(body::PushError::Body(error)) => {
                drop(permit);
                drop(evidence);
                M::diagnostic(mode, &error);
                let code = payload::Error::Body(error).code();
                let code = match unsafe { release_request(row, value, ledger, owner, mode) } {
                    Ok(()) => code,
                    Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
                };
                reset_task::<ID, Flat, _, _>(
                    connection, owner, key, code, registry, index, tasks, quotas, mode,
                );
                return schedule::ControlTurn::idle();
            }
            Err(body::PushError::Codec(error)) => {
                drop(evidence);
                M::diagnostic(mode, error.error());
                let code = reject_code(C::reject_join(error.error()));
                drop(error);
                drop(permit);
                let code = match unsafe { release_request(row, value, ledger, owner, mode) } {
                    Ok(()) => code,
                    Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
                };
                reset_task::<ID, Flat, _, _>(
                    connection, owner, key, code, registry, index, tasks, quotas, mode,
                );
                return schedule::ControlTurn::idle();
            }
        }
    }
    if DATA != 0 && matches!(boundary, Boundary::More) {
        let mut borrowed = value.reborrow();
        let product = borrowed.as_mut_ptr();
        let progress = body::Body::step_open(
            unsafe {
                borrowed.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
                    (*product.as_ptr()).body
                )))
            },
            ledger,
            &mut evidence,
            budget,
        );
        drop(evidence);
        unsafe {
            task_open_result::<ID, I, Flat, C, _, _, _, _, LIVE>(
                row, value, progress, ledger, connection, owner, registry, index, tasks, quotas,
                mode,
            )
        };
        return schedule::ControlTurn::idle();
    }
    let target = row
        .as_mut_ptr()
        .cast::<TaskProduct<'d, Tag, Q, body::admit::Finished>>();
    let mut backing = core::mem::ManuallyDrop::new(value.into_uninit());
    let closed = {
        let mut loan = backing.reborrow();
        let previous = loan
            .as_mut_ptr()
            .cast::<TaskProduct<'d, Tag, Q, body::admit::Open>>();
        let receiver = unsafe {
            loan.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
                (*previous.as_ptr()).body
            )))
            .into_slot()
        };
        match unsafe {
            body::Body::close_at(
                receiver,
                core::ptr::addr_of_mut!((*target.as_ptr()).body).cast(),
            )
        } {
            Ok(receiver) => {
                unsafe { core::ptr::addr_of_mut!((*target.as_ptr()).tag).write(finished_tag) };
                drop(receiver.into_uninit());
                Ok(())
            }
            Err(rejected) => {
                let (receiver, error) = rejected.into_parts();
                drop(receiver.into_uninit());
                Err(error)
            }
        }
    };
    if let Err(error) = closed {
        let mut backing = core::mem::ManuallyDrop::into_inner(backing);
        let previous = backing
            .as_mut_ptr()
            .cast::<TaskProduct<'d, Tag, Q, body::admit::Open>>();
        let value = unsafe { backing.project(previous) };
        drop(evidence);
        M::diagnostic(mode, &error);
        let code = payload::Error::Body(error).code();
        let code = match unsafe { release_request(row, value, ledger, owner, mode) } {
            Ok(()) => code,
            Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
        };
        reset_task::<ID, Flat, _, _>(
            connection, owner, key, code, registry, index, tasks, quotas, mode,
        );
        return schedule::ControlTurn::idle();
    }
    let mut backing = core::mem::ManuallyDrop::into_inner(backing);
    let target = backing
        .as_mut_ptr()
        .cast::<TaskProduct<'d, Tag, Q, body::admit::Finished>>();
    let mut value = unsafe { backing.project(target) };
    let mut borrowed = value.reborrow();
    let product = borrowed.as_mut_ptr();
    let receiver = unsafe {
        borrowed.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
            (*product.as_ptr()).body
        )))
    };
    let part = match body::Body::step_finished(receiver, ledger, &mut evidence, budget) {
        core::task::Poll::Pending => {
            drop(evidence);
            drop(value.into_uninit());
            let mut row = unsafe { row.assume_init() };
            row.move_to_back(o3::depot::array::Index::at::<7>());
            return schedule::ControlTurn::idle();
        }
        core::task::Poll::Ready(Err(error)) => {
            drop(evidence);
            M::diagnostic(mode, &error);
            let code = reject_code(C::reject(&error));
            let code = match unsafe { release_request(row, value, ledger, owner, mode) } {
                Ok(()) => code,
                Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
            };
            reset_task::<ID, Flat, _, _>(
                connection, owner, key, code, registry, index, tasks, quotas, mode,
            );
            drop(error);
            return schedule::ControlTurn::idle();
        }
        core::task::Poll::Ready(Ok(part)) => part,
    };
    let mut vacant = value.into_uninit();
    let pointer = vacant
        .as_mut_ptr()
        .cast::<TaskProduct<'d, Tag, Q, body::admit::Finished>>();
    let id = unsafe { core::ptr::addr_of!((*pointer.as_ptr()).prefix).read() };
    let fields = unsafe { core::ptr::addr_of!((*pointer.as_ptr()).head).read() };
    let receiver = unsafe {
        vacant.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
            (*pointer.as_ptr()).body
        )))
    };
    let request = body::Body::request::<Q, _, _>(receiver, part, fields, id, ledger, &mut evidence);
    drop(evidence);
    unsafe {
        admit_task::<ID, I, _, Flat, Case, Future, S, K, F, M, TOTAL, INDEX, QUOTA, LIVE>(
            row, request, id, connection, owner, parent, registry, index, tasks, quotas, tag,
            maker, app, timer, mode,
        )
    }
}

pub unsafe fn receive_task_finished<
    'row,
    'value,
    'brand,
    'd,
    ID,
    I,
    Flat,
    Q,
    C,
    Tag: Copy,
    O,
    F,
    M,
    const LIVE: bool,
    const DATA: usize,
>(
    row: o3::depot::queue::indexed::lanes::entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    value: credit::raw::Loan<
        slot::Occupied<'value, TaskProduct<'d, Tag, Q, body::admit::Finished>>,
        O,
    >,
    data: [event::DataPayload<'d>; DATA],
    boundary: Boundary,
    ledger: &mut credit::raw::Ledger<'_, O>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Id<'d, ID>,
    registry: &mut registry::Table,
    index: &mut registry::Index<fixed::Id<'brand, 'd, ID>>,
    tasks: pin::Pin<
        &mut dope::core::executor::task::storage::scope::Scope<
            'brand,
            fixed::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
        >,
    >,
    quotas: &mut Flat::Quotas,
    mode: &mut M,
) where
    ID: Identity + 'd,
    O: credit::Origin,
    Q: sark_core::route::Own<'d, Infallible, Infallible, Codec = C>,
    C: body::Codec<'d>,
    F: section::rules::Policy,
    Flat: sark_core::manifold::task::Storage<'d>,
    M: state::Transitions<Id<'d, ID>>,
{
    const {
        assert!(DATA <= 1);
    }
    if DATA == 0 {
        drop(value.into_uninit());
        drop(unsafe { row.assume_init() });
        return;
    }
    let key = row.key();
    let call = identify(owner, key);
    state::Transitions::progress(mode, call);
    if matches!(boundary, Boundary::End) {
        mode.observe(life::Event::InputFinished(call));
    }
    for data in data {
        data.discard();
    }
    let code = match unsafe { release_request(row, value, ledger, owner, mode) } {
        Ok(()) => numbers::ErrorCode::ProtocolError,
        Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
    };
    reset_task::<ID, Flat, _, _>(
        connection, owner, key, code, registry, index, tasks, quotas, mode,
    );
}

unsafe fn start_task<
    'row,
    'value,
    'task,
    'brand,
    'env,
    'd,
    ID,
    I,
    Q,
    C,
    Tag: Copy,
    O,
    Flat,
    Case,
    Future,
    S,
    K,
    F,
    M,
    const TOTAL: usize,
    const INDEX: usize,
    const QUOTA: usize,
>(
    row: schedule::Vacancy<'row, stream::Key, I, 9>,
    mut vacant: credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
    fields: Q::Fields,
    id: sark_http::request::Id<'d>,
    start: body::admit::Start,
    [open_tag, finished_tag, status_tag]: [Tag; 3],
    ledger: &mut credit::raw::Ledger<'_, O>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Id<'d, ID>,
    parent: ready::Target<'d>,
    registry: &mut registry::Table,
    index: &mut registry::Index<fixed::Id<'brand, 'd, ID>>,
    tasks: pin::Pin<
        &'task mut dope::core::executor::task::storage::scope::Scope<
            'brand,
            fixed::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
        >,
    >,
    quotas: &mut [u32; TOTAL],
    tag: Case,
    maker: &K,
    app: &&'env S,
    timer: &dope::core::driver::schedule::clock::timer::Timer<'d>,
    mode: &mut M,
    limits: server::Config,
) -> schedule::ControlTurn<conn::DataBlock>
where
    'd: 'env,
    ID: Identity + 'd,
    O: credit::Origin,
    Q: sark_core::route::Own<'d, Infallible, Infallible, Codec = C>,
    C: body::Codec<'d>,
    Flat: sark_core::manifold::task::Storage<'d, Quotas = [u32; TOTAL]>,
    Case: Copy
        + fixed::selected::Variant<Flat, Value = sark_core::manifold::task::Future<'d, Case, Future>>,
    Future: dope::core::executor::task::Fiber<'d>,
    K: Copy
        + FnOnce(
            (
                Q::Ready,
                &'env S,
                dope::core::driver::schedule::clock::timer::Timer<'d>,
            ),
        ) -> Future,
    F: section::rules::Policy,
    M: state::Transitions<Id<'d, ID>>,
{
    const {
        assert!(size_of::<I>() >= size_of::<TaskProduct<'d, Tag, Q, body::admit::Open>>());
        assert!(align_of::<I>() >= align_of::<TaskProduct<'d, Tag, Q, body::admit::Open>>());
        assert!(size_of::<I>() >= size_of::<TaskProduct<'d, Tag, Q, body::admit::Finished>>());
        assert!(align_of::<I>() >= align_of::<TaskProduct<'d, Tag, Q, body::admit::Finished>>());
    }
    let root = vacant.as_mut_ptr();
    let error = match start {
        body::admit::Start::Open(track) => {
            let output = root.cast::<TaskProduct<'d, Tag, Q, body::admit::Open>>();
            match ReceivingFor::<'d, C, body::admit::Open>::start(
                unsafe {
                    slot::raw::Vacant::new(
                        &mut *core::ptr::addr_of_mut!((*output.as_ptr()).body)
                            .cast::<core::mem::MaybeUninit<_>>(),
                    )
                },
                C::context(id),
                Default::default(),
                track,
            ) {
                Ok(body) => {
                    drop(body.into_uninit());
                    unsafe {
                        core::ptr::addr_of_mut!((*output.as_ptr()).prefix).write(id);
                        core::ptr::addr_of_mut!((*output.as_ptr()).head).write(fields);
                        core::ptr::addr_of_mut!((*output.as_ptr()).tag).write(open_tag);
                    }
                    drop(vacant);
                    drop(unsafe { row.assume_init() });
                    return schedule::ControlTurn::idle();
                }
                Err(error) => error,
            }
        }
        body::admit::Start::Finished(track) => {
            let output = root.cast::<TaskProduct<'d, Tag, Q, body::admit::Finished>>();
            match ReceivingFor::<'d, C, body::admit::Finished>::empty(
                unsafe {
                    slot::raw::Vacant::new(
                        &mut *core::ptr::addr_of_mut!((*output.as_ptr()).body)
                            .cast::<core::mem::MaybeUninit<_>>(),
                    )
                },
                C::context(id),
                track,
            ) {
                Ok(body) => {
                    drop(body.into_uninit());
                    unsafe {
                        core::ptr::addr_of_mut!((*output.as_ptr()).prefix).write(id);
                        core::ptr::addr_of_mut!((*output.as_ptr()).head).write(fields);
                        core::ptr::addr_of_mut!((*output.as_ptr()).tag).write(finished_tag);
                    }
                    let value = unsafe { vacant.project(output) };
                    return unsafe {
                        task_finished::<
                            ID,
                            I,
                            Q,
                            C,
                            Tag,
                            O,
                            Flat,
                            Case,
                            Future,
                            S,
                            K,
                            F,
                            M,
                            TOTAL,
                            INDEX,
                            QUOTA,
                            false,
                        >(
                            row,
                            value,
                            ledger,
                            body::DEFAULT_BUILD_STEP_BUDGET,
                            connection,
                            owner,
                            parent,
                            registry,
                            index,
                            tasks,
                            quotas,
                            tag,
                            maker,
                            app,
                            timer,
                            mode,
                        )
                    };
                }
                Err(error) => error,
            }
        }
    };
    let code = C::reject_init(&error).status();
    drop(error);
    drop(fields);
    drop(vacant);
    unsafe {
        status::<I, Tag, _, _, _, _, 9, true>(
            row,
            status_tag,
            code,
            connection,
            owner,
            limits.max_outbound_bytes,
            mode,
        )
    };
    schedule::ControlTurn::idle()
}

unsafe fn seed_request<
    'row,
    'value,
    'd,
    I,
    Q,
    C,
    G,
    S,
    Tag: Copy,
    O,
    F,
    Owner: Copy,
    M,
    P,
    const FINISHED: bool,
>(
    selected: credit::raw::Loan<
        slot::Occupied<'value, schedule::Entry<'row, stream::Key, I, 9>>,
        O,
    >,
    method: &sark_http::method::Method,
    app: &S,
    ids: &sark_http::request::Seq<'d>,
    receiving: Tag,
    status_tag: Tag,
    ledger: &mut credit::raw::Ledger<'_, O>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Owner,
    limits: server::Config,
    mode: &mut M,
    report: &mut P,
) -> Result<
    Option<credit::raw::Loan<slot::Occupied<'value, schedule::Entry<'row, stream::Key, I, 9>>, O>>,
    numbers::ErrorCode,
>
where
    I: OutputLayout<'d>,
    Q: sark_core::route::Own<'d, Infallible, Infallible, Codec = C>,
    Q::Head: sark_core::request::raw::Read<Q>,
    C: body::Codec<'d>,
    C::SeedError: Into<dope::core::BranchError<C::InitError, C::JoinError>>,
    G: sark_core::route::guard::Guard<S>,
    O: credit::Origin,
    F: rules::Policy,
    M: state::Transitions<Owner>,
    P: server::app::Response<Owner>,
{
    const {
        assert!(size_of::<I>() >= size_of::<TaskProduct<'d, Tag, Q, body::admit::Open>>());
        assert!(align_of::<I>() >= align_of::<TaskProduct<'d, Tag, Q, body::admit::Open>>());
        assert!(size_of::<I>() >= size_of::<TaskProduct<'d, Tag, Q, body::admit::Finished>>());
        assert!(align_of::<I>() >= align_of::<TaskProduct<'d, Tag, Q, body::admit::Finished>>());
        assert!(
            offset_of!(TaskProduct<'d, Tag, Q, body::admit::Open>, head)
                == offset_of!(TaskProduct<'d, Tag, Q, body::admit::Finished>, head)
        );
        assert!(
            offset_of!(TaskProduct<'d, Tag, Q, body::admit::Open>, prefix)
                == offset_of!(TaskProduct<'d, Tag, Q, body::admit::Finished>, prefix)
        );
    }
    let selected = if FINISHED {
        unsafe {
            guard::<
                I,
                Q,
                body::Body<'d, C::Buffer, Infallible, Infallible, body::admit::Buffered>,
                core::mem::MaybeUninit<server::response::Head<'d>>,
                Tag,
                G,
                S,
                O,
                F,
                event::Retirement,
                Owner,
                M,
                P,
                9,
                true,
                false,
                false,
            >(
                selected, method, app, ledger, connection, owner, mode, report,
            )
        }
    } else {
        unsafe {
            guard::<
                I,
                Q,
                body::Body<'d, C::Buffer, Infallible, Infallible>,
                core::mem::MaybeUninit<server::response::Head<'d>>,
                Tag,
                G,
                S,
                O,
                F,
                event::Retirement,
                Owner,
                M,
                P,
                9,
                true,
                false,
                false,
            >(
                selected, method, app, ledger, connection, owner, mode, report,
            )
        }
    };
    let selected = match selected {
        Ok(selected) => selected,
        Err(ControlFlow::Continue(())) => return Ok(None),
        Err(ControlFlow::Break(code)) => return Err(code),
    };
    let mut root = core::mem::ManuallyDrop::new(selected.into_uninit());
    let metadata = root
        .as_mut_ptr()
        .cast::<schedule::Entry<'row, stream::Key, I, 9>>();
    let base = unsafe { (*metadata.as_ptr()).as_mut_ptr() };
    let call = identify(owner, unsafe { (*metadata.as_ptr()).key() });
    let previous = base.cast::<Buffered<
        Tag,
        ParsedHead<Q>,
        body::Body<'d, C::Buffer, Infallible, Infallible>,
        core::mem::MaybeUninit<server::response::Head<'d>>,
    >>();
    let head = unsafe { core::ptr::addr_of!((*previous.as_ptr()).head).read() };
    let head = <Q::Head as sark_core::request::raw::Read<Q>>::project(head);
    let id = match ids.try_next() {
        Ok(id) => id,
        Err(_) => {
            drop(head);
            let released = if FINISHED {
                let loan = root.reborrow();
                let previous = base.cast::<Buffered<
                    Tag,
                    ParsedHead<Q>,
                    body::Body<'d, C::Buffer, Infallible, Infallible, body::admit::Buffered>,
                    core::mem::MaybeUninit<server::response::Head<'d>>,
                >>();
                let body = unsafe {
                    loan.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
                        (*previous.as_ptr()).body
                    )))
                    .into_slot()
                };
                body::Release::release(body).try_abandon(ledger, &mut mode.body(call))
            } else {
                let loan = root.reborrow();
                let body = unsafe {
                    loan.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
                        (*previous.as_ptr()).body
                    )))
                    .into_slot()
                };
                body::Release::release(body).try_abandon(ledger, &mut mode.body(call))
            };
            let row = unsafe {
                root.as_mut_ptr()
                    .cast::<schedule::Entry<'row, stream::Key, I, 9>>()
                    .as_ptr()
                    .read()
            };
            drop(row.into_uninit());
            return Err(match released {
                Ok(()) => numbers::ErrorCode::RefusedStream,
                Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
            });
        }
    };
    let fields = match Q::fields(
        <Q::Head as sark_core::request::raw::Projection<Q>>::retain(head),
        id,
    ) {
        Ok(fields) => fields,
        Err(error) => {
            let code = Q::reject(error).status();
            let released = if FINISHED {
                let loan = root.reborrow();
                let previous = base.cast::<Buffered<
                    Tag,
                    ParsedHead<Q>,
                    body::Body<'d, C::Buffer, Infallible, Infallible, body::admit::Buffered>,
                    core::mem::MaybeUninit<server::response::Head<'d>>,
                >>();
                let body = unsafe {
                    loan.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
                        (*previous.as_ptr()).body
                    )))
                    .into_slot()
                };
                body::Release::release(body).try_abandon(ledger, &mut mode.body(call))
            } else {
                let loan = root.reborrow();
                let body = unsafe {
                    loan.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
                        (*previous.as_ptr()).body
                    )))
                    .into_slot()
                };
                body::Release::release(body).try_abandon(ledger, &mut mode.body(call))
            };
            let row = unsafe {
                root.as_mut_ptr()
                    .cast::<schedule::Entry<'row, stream::Key, I, 9>>()
                    .as_ptr()
                    .read()
            }
            .into_uninit();
            return match released {
                Ok(()) => {
                    unsafe {
                        status::<I, Tag, _, _, _, _, 9, true>(
                            row,
                            status_tag,
                            code,
                            connection,
                            owner,
                            limits.max_outbound_bytes,
                            mode,
                        )
                    };
                    Ok(None)
                }
                Err(error) => {
                    drop(row);
                    Err(payload::Error::Body(body::Error::Credit(error)).code())
                }
            };
        }
    };
    let seeded = if FINISHED {
        let loan = root.reborrow();
        let previous = base.cast::<Buffered<
            Tag,
            ParsedHead<Q>,
            body::Body<'d, C::Buffer, Infallible, Infallible, body::admit::Buffered>,
            core::mem::MaybeUninit<server::response::Head<'d>>,
        >>();
        let input = unsafe {
            loan.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
                (*previous.as_ptr()).body
            )))
            .into_slot()
        };
        let target = base.cast::<TaskProduct<'d, Tag, Q, body::admit::Finished>>();
        unsafe {
            ReceivingFor::<'d, C, body::admit::Finished>::seed_at(
                input,
                core::ptr::addr_of_mut!((*target.as_ptr()).body).cast(),
                C::context(id),
            )
        }
        .map(|body| drop(body.into_uninit()))
    } else {
        let loan = root.reborrow();
        let input = unsafe {
            loan.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
                (*previous.as_ptr()).body
            )))
            .into_slot()
        };
        let target = base.cast::<TaskProduct<'d, Tag, Q, body::admit::Open>>();
        unsafe {
            ReceivingFor::<'d, C, body::admit::Open>::seed_at(
                input,
                core::ptr::addr_of_mut!((*target.as_ptr()).body).cast(),
                C::context(id),
            )
        }
        .map(|body| drop(body.into_uninit()))
    };
    if let Err((release, error)) = seeded {
        drop(fields);
        let reclaimed = release.try_abandon(ledger, &mut mode.body(call));
        let row = unsafe {
            root.as_mut_ptr()
                .cast::<schedule::Entry<'row, stream::Key, I, 9>>()
                .as_ptr()
                .read()
        }
        .into_uninit();
        return match error.into() {
            dope::core::BranchError::First(error) => match reclaimed {
                Ok(()) => {
                    M::diagnostic(mode, &error);
                    let code = C::reject_init(&error).status();
                    drop(error);
                    unsafe {
                        status::<I, Tag, _, _, _, _, 9, true>(
                            row,
                            status_tag,
                            code,
                            connection,
                            owner,
                            limits.max_outbound_bytes,
                            mode,
                        )
                    };
                    Ok(None)
                }
                Err(reclaim) => {
                    drop(row);
                    M::diagnostic(mode, &error);
                    let _ = C::reject_init(&error).status();
                    drop(error);
                    Err(payload::Error::Body(body::Error::Credit(reclaim)).code())
                }
            },
            dope::core::BranchError::Second(error) => {
                drop(row);
                M::diagnostic(mode, &error);
                let code = reject_code(C::reject_join(&error));
                drop(error);
                Err(match reclaimed {
                    Ok(()) => code,
                    Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
                })
            }
        };
    }
    let target = base.cast::<TaskProduct<'d, Tag, Q, body::admit::Open>>();
    unsafe {
        core::ptr::addr_of_mut!((*target.as_ptr()).prefix).write(id);
        core::ptr::addr_of_mut!((*target.as_ptr()).head).write(fields);
        core::ptr::addr_of_mut!((*target.as_ptr()).tag).write(receiving);
    }
    let mut root = core::mem::ManuallyDrop::into_inner(root);
    let metadata = root
        .as_mut_ptr()
        .cast::<schedule::Entry<'row, stream::Key, I, 9>>();
    Ok(Some(unsafe { root.project(metadata) }))
}

pub unsafe fn begin_task<
    'task,
    'brand,
    'env,
    'd,
    ID,
    I,
    Q,
    C,
    Tag: Copy,
    Flat,
    Case,
    Future,
    S,
    K,
    F,
    M,
    const TOTAL: usize,
    const INDEX: usize,
    const QUOTA: usize,
>(
    requests: &mut schedule::Runtime<stream::Key, I, conn::DataBlock, 9>,
    account: &mut credit::raw::Account,
    key: stream::Key,
    head: RequestHead<Q>,
    length: Option<usize>,
    max_body: usize,
    boundary: Boundary,
    ids: &sark_http::request::Seq<'d>,
    [open_tag, finished_tag, status_tag]: [Tag; 3],
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Id<'d, ID>,
    parent: ready::Target<'d>,
    registry: &mut registry::Table,
    index: &mut registry::Index<fixed::Id<'brand, 'd, ID>>,
    tasks: pin::Pin<
        &'task mut dope::core::executor::task::storage::scope::Scope<
            'brand,
            fixed::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
        >,
    >,
    quotas: &mut [u32; TOTAL],
    tag: Case,
    maker: &K,
    app: &&'env S,
    timer: &dope::core::driver::schedule::clock::timer::Timer<'d>,
    mode: &mut M,
    limits: server::Config,
) -> Result<ControlFlow<numbers::ErrorCode>, conn::Error>
where
    'd: 'env,
    ID: Identity + 'd,
    Q: sark_core::route::Own<'d, Infallible, Infallible, Codec = C>,
    C: body::Codec<'d>,
    Flat: sark_core::manifold::task::Storage<'d, Quotas = [u32; TOTAL]>,
    Case: Copy
        + fixed::selected::Variant<Flat, Value = sark_core::manifold::task::Future<'d, Case, Future>>,
    Future: dope::core::executor::task::Fiber<'d>,
    K: Copy
        + FnOnce(
            (
                Q::Ready,
                &'env S,
                dope::core::driver::schedule::clock::timer::Timer<'d>,
            ),
        ) -> Future,
    F: section::rules::Policy,
    M: state::Transitions<Id<'d, ID>>,
{
    account.scope(|mut ledger| {
        let selected = {
            let requests: &mut schedule::Records<stream::Key, I, 9> = requests;
            requests.try_vacant(key, ())
        };
        let mut selected = core::mem::ManuallyDrop::new(selected);
        let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
        let call = identify(owner, key);
        let start = match body::admit::Plan::new(
            <C::Buffer as body::Buffer<'d>>::INTAKE.retention(),
            max_body,
            body::admit::Length::from_option(length),
        )
        .try_start(limits.max_request_body_bytes, boundary)
        {
            Ok(start) => start,
            Err(error) => {
                if matches!(boundary, Boundary::End) {
                    mode.observe(life::Event::InputFinished(call));
                }
                let code = payload::Error::Body(error).code();
                drop(head);
                drop(input);
                return Ok(ControlFlow::Break(code));
            }
        };
        mode.observe(life::Event::HeadAdmitted(call));
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(call));
        }
        let id = match ids.try_next() {
            Ok(id) => id,
            Err(_) => {
                drop(input);
                drop(head);
                return Ok(ControlFlow::Break(numbers::ErrorCode::RefusedStream));
            }
        };
        let fields = match Q::fields(
            <Q::Head as sark_core::request::raw::Projection<Q>>::retain(head),
            id,
        ) {
            Ok(fields) => fields,
            Err(error) => {
                drop(input);
                let code = Q::reject(error).status();
                return Ok(
                    match unsafe {
                        queue_status::<_, Tag, _, _, _, _, 9, true>(
                            requests,
                            connection,
                            owner,
                            key,
                            limits.max_outbound_bytes,
                            code,
                            status_tag,
                            mode,
                        )
                    } {
                        Ok(()) => ControlFlow::Continue(()),
                        Err(code) => ControlFlow::Break(code),
                    },
                );
            }
        };
        let turn = match unsafe { input.as_mut_ptr().as_ptr().read() } {
            Ok((mut row, ())) => {
                let pointer = row.as_mut_ptr().cast::<core::mem::MaybeUninit<I>>();
                let vacant = unsafe { input.vacate(pointer) };
                let turn = unsafe {
                    start_task::<
                        ID,
                        I,
                        Q,
                        C,
                        Tag,
                        _,
                        Flat,
                        Case,
                        Future,
                        S,
                        K,
                        F,
                        M,
                        TOTAL,
                        INDEX,
                        QUOTA,
                    >(
                        row,
                        vacant,
                        fields,
                        id,
                        start,
                        [open_tag, finished_tag, status_tag],
                        &mut ledger,
                        connection,
                        owner,
                        parent,
                        registry,
                        index,
                        tasks,
                        quotas,
                        tag,
                        maker,
                        app,
                        timer,
                        mode,
                        limits,
                    )
                };
                turn
            }
            Err(slot) => {
                return match start {
                    body::admit::Start::Open(track) => {
                        let mut memory = core::mem::MaybeUninit::uninit();
                        let body = ReceivingFor::<'d, C, body::admit::Open>::start(
                            slot::raw::Vacant::new(&mut memory),
                            C::context(id),
                            Default::default(),
                            track,
                        );
                        let body = match body {
                            Ok(body) => {
                                let mut body = core::mem::ManuallyDrop::new(body.into_uninit());
                                let pointer =
                                    unsafe { NonNull::new_unchecked(body.get_mut().as_mut_ptr()) };
                                unsafe { input.project(pointer) }
                            }
                            Err(error) => {
                                let code = C::reject_init(&error).status();
                                drop(input.into_uninit());
                                drop(fields);
                                return Ok(
                                    match unsafe {
                                        queue_status::<_, Tag, _, _, _, _, 9, true>(
                                            requests,
                                            connection,
                                            owner,
                                            key,
                                            limits.max_outbound_bytes,
                                            code,
                                            status_tag,
                                            mode,
                                        )
                                    } {
                                        Ok(()) => ControlFlow::Continue(()),
                                        Err(code) => ControlFlow::Break(code),
                                    },
                                );
                            }
                        };
                        drop(fields);
                        let released = body::Release::release(body)
                            .try_abandon(&mut ledger, &mut mode.body(call))
                            .map_err(|error| payload::Error::Body(body::Error::Credit(error)));
                        Err(incoming_error(slot, released))
                    }
                    body::admit::Start::Finished(track) => {
                        let mut memory = core::mem::MaybeUninit::uninit();
                        let body = ReceivingFor::<'d, C, body::admit::Finished>::empty(
                            slot::raw::Vacant::new(&mut memory),
                            C::context(id),
                            track,
                        );
                        let body = match body {
                            Ok(body) => {
                                let mut body = core::mem::ManuallyDrop::new(body.into_uninit());
                                let pointer =
                                    unsafe { NonNull::new_unchecked(body.get_mut().as_mut_ptr()) };
                                unsafe { input.project(pointer) }
                            }
                            Err(error) => {
                                let code = C::reject_init(&error).status();
                                drop(input.into_uninit());
                                drop(fields);
                                return Ok(
                                    match unsafe {
                                        queue_status::<_, Tag, _, _, _, _, 9, true>(
                                            requests,
                                            connection,
                                            owner,
                                            key,
                                            limits.max_outbound_bytes,
                                            code,
                                            status_tag,
                                            mode,
                                        )
                                    } {
                                        Ok(()) => ControlFlow::Continue(()),
                                        Err(code) => ControlFlow::Break(code),
                                    },
                                );
                            }
                        };
                        drop(fields);
                        let released = body::Release::release(body)
                            .try_abandon(&mut ledger, &mut mode.body(call))
                            .map_err(|error| payload::Error::Body(body::Error::Credit(error)));
                        Err(incoming_error(slot, released))
                    }
                };
            }
        };
        requests.account(turn);
        Ok(ControlFlow::Continue(()))
    })
}

pub unsafe fn begin_guarded_task<
    'task,
    'brand,
    'env,
    'd,
    ID,
    I,
    Q,
    C,
    G,
    Tag: Copy,
    Flat,
    Case,
    Future,
    S,
    K,
    F,
    M,
    P,
    const TOTAL: usize,
    const INDEX: usize,
    const QUOTA: usize,
>(
    requests: &mut schedule::Runtime<stream::Key, I, conn::DataBlock, 9>,
    account: &mut credit::raw::Account,
    key: stream::Key,
    head: ParsedHead<Q>,
    method: &sark_http::method::Method,
    length: Option<usize>,
    max_body: usize,
    boundary: Boundary,
    ids: &sark_http::request::Seq<'d>,
    [open_tag, finished_tag, status_tag]: [Tag; 3],
    [guard_open, guard_finished]: [Tag; 2],
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Id<'d, ID>,
    parent: ready::Target<'d>,
    registry: &mut registry::Table,
    index: &mut registry::Index<fixed::Id<'brand, 'd, ID>>,
    tasks: pin::Pin<
        &'task mut dope::core::executor::task::storage::scope::Scope<
            'brand,
            fixed::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
        >,
    >,
    quotas: &mut [u32; TOTAL],
    tag: Case,
    maker: &K,
    app: &&'env S,
    timer: &dope::core::driver::schedule::clock::timer::Timer<'d>,
    mode: &mut M,
    report: &mut P,
    limits: server::Config,
) -> Result<ControlFlow<numbers::ErrorCode>, conn::Error>
where
    I: OutputLayout<
            'd,
            HeadTag = Tag,
            BodyTag = Tag,
            BodyState = sark_core::manifold::task::response::State,
        >,
    'd: 'env,
    ID: Identity + 'd,
    Q: sark_core::route::Own<'d, Infallible, Infallible, Codec = C>,
    C: body::Codec<'d>,
    Q::Head: sark_core::request::raw::Read<Q>,
    G: sark_core::route::guard::Guard<S>,
    Flat: sark_core::manifold::task::Storage<'d, Quotas = [u32; TOTAL]>,
    Case: Copy
        + fixed::selected::Variant<Flat, Value = sark_core::manifold::task::Future<'d, Case, Future>>,
    Future: dope::core::executor::task::Fiber<'d>,
    K: Copy
        + FnOnce(
            (
                Q::Ready,
                &'env S,
                dope::core::driver::schedule::clock::timer::Timer<'d>,
            ),
        ) -> Future,
    F: section::rules::Policy,
    M: state::Transitions<Id<'d, ID>>,
    P: server::app::Response<Id<'d, ID>>,
{
    account.scope(|mut ledger| {
        let selected = {
            let requests: &mut schedule::Records<stream::Key, I, 9> = requests;
            requests.try_vacant(key, ())
        };
        let mut selected = core::mem::ManuallyDrop::new(selected);
        let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
        let call = identify(owner, key);
        let start = match body::admit::Plan::new(
            <C::Buffer as body::Buffer<'d>>::INTAKE.retention(),
            max_body,
            body::admit::Length::from_option(length),
        )
        .try_start(limits.max_request_body_bytes, boundary)
        {
            Ok(start) => start,
            Err(error) => {
                if matches!(boundary, Boundary::End) {
                    mode.observe(life::Event::InputFinished(call));
                }
                let code = payload::Error::Body(error).code();
                drop(head);
                drop(input);
                return Ok(ControlFlow::Break(code));
            }
        };
        mode.observe(life::Event::HeadAdmitted(call));
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(call));
        }
        let headers_ready = connection.output().len() < limits.max_outbound_bytes
            && connection.streams().headers().is_ready();
        let mut row = match unsafe { input.as_mut_ptr().as_ptr().read() } {
            Ok((row, ())) => row,
            Err(error) => {
                drop(input.into_uninit());
                drop(head);
                return if headers_ready {
                    Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm))
                } else {
                    Err(incoming_error(error, Ok(())))
                };
            }
        };
        let target = row.as_mut_ptr().cast::<core::mem::MaybeUninit<I>>();
        let vacant = unsafe { input.vacate(target) };
        if !headers_ready {
            unsafe {
                initialize_buffered::<
                    I,
                    Tag,
                    ParsedHead<Q>,
                    core::mem::MaybeUninit<server::response::Head<'d>>,
                    C::Buffer,
                    _,
                    9,
                >(
                    row,
                    vacant,
                    head,
                    start,
                    [guard_open, guard_finished],
                    o3::depot::array::Index::at::<8>(),
                )
            };
            return Ok(ControlFlow::Continue(()));
        }
        let (row, vacant, head) = match unsafe {
            initial_guard::<I, Q, G, S, _, F, event::Retirement, Id<'d, ID>, M, P, 9, true>(
                row,
                vacant,
                head,
                method,
                *app,
                &mut ledger,
                connection,
                owner,
                mode,
                report,
            )
        } {
            Ok(request) => request,
            Err(control) => return Ok(control),
        };
        let id = match ids.try_next() {
            Ok(id) => id,
            Err(_) => {
                drop(vacant);
                drop(row);
                drop(head);
                return Ok(ControlFlow::Break(numbers::ErrorCode::RefusedStream));
            }
        };
        let fields = match Q::fields(
            <Q::Head as sark_core::request::raw::Projection<Q>>::retain(head),
            id,
        ) {
            Ok(fields) => fields,
            Err(error) => {
                drop(vacant);
                drop(row);
                let code = Q::reject(error).status();
                return Ok(
                    match unsafe {
                        queue_status::<_, Tag, _, _, _, _, 9, true>(
                            requests,
                            connection,
                            owner,
                            key,
                            limits.max_outbound_bytes,
                            code,
                            status_tag,
                            mode,
                        )
                    } {
                        Ok(()) => ControlFlow::Continue(()),
                        Err(code) => ControlFlow::Break(code),
                    },
                );
            }
        };
        let turn = unsafe {
            start_task::<ID, I, Q, C, Tag, _, Flat, Case, Future, S, K, F, M, TOTAL, INDEX, QUOTA>(
                row,
                vacant,
                fields,
                id,
                start,
                [open_tag, finished_tag, status_tag],
                &mut ledger,
                connection,
                owner,
                parent,
                registry,
                index,
                tasks,
                quotas,
                tag,
                maker,
                app,
                timer,
                mode,
                limits,
            )
        };
        requests.account(turn);
        Ok(ControlFlow::Continue(()))
    })
}

pub unsafe fn guard_task_open<'row, 'value, 'd, I, Q, C, G, S, Tag: Copy, O, F, Owner: Copy, M, P>(
    mut input: credit::raw::Loan<
        slot::Occupied<'value, schedule::Entry<'row, stream::Key, I, 9>>,
        O,
    >,
    method: &sark_http::method::Method,
    app: &S,
    ids: &sark_http::request::Seq<'d>,
    receiving: Tag,
    status: Tag,
    ledger: &mut credit::raw::Ledger<'_, O>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Owner,
    limits: server::Config,
    mode: &mut M,
    report: &mut P,
) -> ControlFlow<numbers::ErrorCode>
where
    I: OutputLayout<
            'd,
            HeadTag = Tag,
            BodyTag = Tag,
            BodyState = sark_core::manifold::task::response::State,
        >,
    Q: sark_core::route::Own<'d, Infallible, Infallible, Codec = C>,
    Q::Head: sark_core::request::raw::Read<Q>,
    C: body::Codec<'d>,
    C::SeedError: Into<dope::core::BranchError<C::InitError, C::JoinError>>,
    G: sark_core::route::guard::Guard<S>,
    O: credit::Origin,
    F: section::rules::Policy,
    M: state::Transitions<Owner>,
    P: server::app::Response<Owner>,
{
    let metadata = input.as_mut_ptr();
    let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() }.cast::<Buffered<
        Tag,
        ParsedHead<Q>,
        body::Body<'d, C::Buffer, Infallible, Infallible>,
        core::mem::MaybeUninit<server::response::Head<'d>>,
    >>();
    let len = unsafe { &*core::ptr::addr_of!((*pointer.as_ptr()).body) }.len();
    match unsafe {
        seed_request::<I, Q, C, G, S, Tag, O, F, Owner, M, P, false>(
            input, method, app, ids, receiving, status, ledger, connection, owner, limits, mode,
            report,
        )
    } {
        Ok(Some(input)) => {
            let mut metadata = core::mem::ManuallyDrop::new(input.into_uninit());
            let mut row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
            if len != 0 {
                row.move_to_back(o3::depot::array::Index::at::<7>());
            }
            ControlFlow::Continue(())
        }
        Ok(None) => ControlFlow::Continue(()),
        Err(code) => ControlFlow::Break(code),
    }
}

pub unsafe fn guard_task_finished<
    'row,
    'value,
    'task,
    'brand,
    'env,
    'd,
    ID,
    I,
    Q,
    C,
    G,
    Tag: Copy,
    O,
    Flat,
    Case,
    Future,
    S,
    K,
    F,
    M,
    P,
    const TOTAL: usize,
    const INDEX: usize,
    const QUOTA: usize,
>(
    input: credit::raw::Loan<slot::Occupied<'value, schedule::Entry<'row, stream::Key, I, 9>>, O>,
    method: &sark_http::method::Method,
    ids: &sark_http::request::Seq<'d>,
    receiving: Tag,
    status: Tag,
    ledger: &mut credit::raw::Ledger<'_, O>,
    budget: core::num::NonZero<usize>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Id<'d, ID>,
    parent: ready::Target<'d>,
    registry: &mut registry::Table,
    index: &mut registry::Index<fixed::Id<'brand, 'd, ID>>,
    tasks: pin::Pin<
        &'task mut dope::core::executor::task::storage::scope::Scope<
            'brand,
            fixed::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
        >,
    >,
    quotas: &mut [u32; TOTAL],
    tag: Case,
    maker: &K,
    app: &&'env S,
    timer: &dope::core::driver::schedule::clock::timer::Timer<'d>,
    mode: &mut M,
    report: &mut P,
    limits: server::Config,
) -> (
    ControlFlow<numbers::ErrorCode>,
    schedule::ControlTurn<conn::DataBlock>,
)
where
    'd: 'env,
    ID: Identity + 'd,
    O: credit::Origin,
    Q: sark_core::route::Own<'d, Infallible, Infallible, Codec = C>,
    C: body::Codec<'d>,
    C::SeedError: Into<dope::core::BranchError<C::InitError, C::JoinError>>,
    Q::Head: sark_core::request::raw::Read<Q>,
    G: sark_core::route::guard::Guard<S>,
    I: OutputLayout<
            'd,
            HeadTag = Tag,
            BodyTag = Tag,
            BodyState = sark_core::manifold::task::response::State,
        >,
    Flat: sark_core::manifold::task::Storage<'d, Quotas = [u32; TOTAL]>,
    Case: Copy
        + fixed::selected::Variant<Flat, Value = sark_core::manifold::task::Future<'d, Case, Future>>,
    Future: dope::core::executor::task::Fiber<'d>,
    K: Copy
        + FnOnce(
            (
                Q::Ready,
                &'env S,
                dope::core::driver::schedule::clock::timer::Timer<'d>,
            ),
        ) -> Future,
    F: section::rules::Policy,
    M: state::Transitions<Id<'d, ID>>,
    P: server::app::Response<Id<'d, ID>>,
{
    let mut input = match unsafe {
        seed_request::<I, Q, C, G, S, Tag, O, F, Id<'d, ID>, M, P, true>(
            input, method, *app, ids, receiving, status, ledger, connection, owner, limits, mode,
            report,
        )
    } {
        Ok(Some(input)) => input,
        Ok(None) => return (ControlFlow::Continue(()), schedule::ControlTurn::idle()),
        Err(code) => return (ControlFlow::Break(code), schedule::ControlTurn::idle()),
    };
    let metadata = input.as_mut_ptr();
    let pointer =
        unsafe { (*metadata.as_ptr()).as_mut_ptr() }
            .cast::<TaskProduct<'d, Tag, Q, body::admit::Finished>>();
    let value = unsafe { input.project(pointer) };
    let row = unsafe { metadata.as_ptr().read() };
    // This guard turn performs at most one selected poll. The caller retains
    // the event loop and its next Work check; publication is recorded directly.
    let turn = unsafe {
        task_finished::<
            ID,
            I,
            Q,
            C,
            Tag,
            O,
            Flat,
            Case,
            Future,
            S,
            K,
            F,
            M,
            TOTAL,
            INDEX,
            QUOTA,
            true,
        >(
            row, value, ledger, budget, connection, owner, parent, registry, index, tasks, quotas,
            tag, maker, app, timer, mode,
        )
    };
    (ControlFlow::Continue(()), turn)
}

unsafe fn initialize_duplex<'d, I, H, Tag: Copy, F, Owner: Copy, M, const GUARDED: bool>(
    mut row: schedule::Vacancy<'_, stream::Key, I, 9>,
    head: H,
    length: Option<usize>,
    boundary: Boundary,
    [open, finished]: [Tag; 2],
    connection: &Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Owner,
    limits: server::Config,
    mode: &mut M,
) where
    F: section::rules::Policy,
    M: state::Transitions<Owner>,
{
    type Product<'d, Tag, H> = server::response::raw::Duplex<'d, Tag, H, event::Buf<'d>>;
    const {
        assert!(size_of::<I>() >= size_of::<Product<'d, Tag, H>>());
        assert!(align_of::<I>() >= align_of::<Product<'d, Tag, H>>());
    }
    let key = row.key();
    let pointer = row.as_mut_ptr().cast::<Product<'d, Tag, H>>().as_ptr();
    unsafe {
        core::ptr::addr_of_mut!((*pointer).head).write(head);
        core::ptr::addr_of_mut!((*pointer).content_length).write(length);
        core::ptr::addr_of_mut!((*pointer).body).write(event::Buf::new());
        core::ptr::addr_of_mut!((*pointer).tag).write(match boundary {
            Boundary::More => open,
            Boundary::End => finished,
        });
    }
    let mut row = unsafe { row.assume_init() };
    let lane = if GUARDED {
        o3::depot::array::Index::at::<8>()
    } else if connection.output().len() >= limits.max_outbound_bytes {
        o3::depot::array::Index::at::<4>()
    } else {
        o3::depot::array::Index::at::<0>()
    };
    row.move_to_back(lane);
    if !GUARDED {
        state::Transitions::ready(mode, identify(owner, key));
    }
}

/// # Safety
/// head and both tags are the parser-selected Duplex schema in I.
pub unsafe fn begin_duplex<'d, I, H, Tag: Copy, F, Owner: Copy, M>(
    requests: &mut schedule::Runtime<stream::Key, I, conn::DataBlock, 9>,
    key: stream::Key,
    head: H,
    length: Option<usize>,
    boundary: Boundary,
    tags: [Tag; 2],
    connection: &Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Owner,
    limits: server::Config,
    mode: &mut M,
) -> Result<ControlFlow<numbers::ErrorCode>, conn::Error>
where
    F: section::rules::Policy,
    M: state::Transitions<Owner>,
{
    let call = identify(owner, key);
    let requests: &mut schedule::Records<stream::Key, I, 9> = requests;
    let selected = requests.try_vacant(key, ());
    mode.observe(life::Event::HeadAdmitted(call));
    if matches!(boundary, Boundary::End) {
        mode.observe(life::Event::InputFinished(call));
    }
    let (row, ()) = match selected {
        Ok(row) => row,
        Err(error) => {
            drop(head);
            return Err(incoming_error(error, Ok(())));
        }
    };
    unsafe {
        initialize_duplex::<I, H, Tag, F, Owner, M, false>(
            row, head, length, boundary, tags, connection, owner, limits, mode,
        );
    }
    Ok(ControlFlow::Continue(()))
}

/// # Safety
/// Both guarded and projected Duplex products belong to this exact carrier.
pub unsafe fn begin_guarded_duplex<'d, I, Q, G, S, Tag: Copy, F, Owner: Copy, M, P>(
    requests: &mut schedule::Runtime<stream::Key, I, conn::DataBlock, 9>,
    account: &mut credit::raw::Account,
    key: stream::Key,
    head: ParsedHead<Q>,
    method: &sark_http::method::Method,
    length: Option<usize>,
    boundary: Boundary,
    tags: [Tag; 2],
    guarded: [Tag; 2],
    app: &S,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Owner,
    limits: server::Config,
    mode: &mut M,
    report: &mut P,
) -> Result<ControlFlow<numbers::ErrorCode>, conn::Error>
where
    I: OutputLayout<'d>,
    Q: sark_core::route::Schema,
    Q::Head: sark_core::request::raw::Read<Q>,
    G: sark_core::route::guard::Guard<S>,
    F: section::rules::Policy,
    M: state::Transitions<Owner>,
    P: server::app::Response<Owner>,
{
    account.scope(|mut ledger| {
        let selected = {
            let requests: &mut schedule::Records<stream::Key, I, 9> = requests;
            requests.try_vacant(key, ())
        };
        let mut selected = core::mem::ManuallyDrop::new(selected);
        let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
        let call = identify(owner, key);
        mode.observe(life::Event::HeadAdmitted(call));
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(call));
        }
        let ready = connection.output().len() < limits.max_outbound_bytes
            && connection.streams().headers().is_ready();
        let mut row = match unsafe { input.as_mut_ptr().as_ptr().read() } {
            Ok((row, ())) => row,
            Err(error) => {
                drop(input.into_uninit());
                drop(head);
                return if ready {
                    Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm))
                } else {
                    Err(incoming_error(error, Ok(())))
                };
            }
        };
        if !ready {
            drop(input.into_uninit());
            unsafe {
                initialize_duplex::<I, _, Tag, F, Owner, M, true>(
                    row, head, length, boundary, guarded, connection, owner, limits, mode,
                );
            }
            return Ok(ControlFlow::Continue(()));
        }
        let pointer = row.as_mut_ptr().cast::<core::mem::MaybeUninit<I>>();
        let value = unsafe { input.vacate(pointer) };
        let (row, value, head) = match unsafe {
            initial_guard::<I, Q, G, S, _, F, event::Retirement, Owner, M, P, 9, true>(
                row,
                value,
                head,
                method,
                app,
                &mut ledger,
                connection,
                owner,
                mode,
                report,
            )
        } {
            Ok(request) => request,
            Err(control) => return Ok(control),
        };
        drop(value);
        unsafe {
            initialize_duplex::<I, _, Tag, F, Owner, M, false>(
                row, head, length, boundary, tags, connection, owner, limits, mode,
            );
        }
        Ok(ControlFlow::Continue(()))
    })
}

pub unsafe fn guard_duplex<'row, 'value, 'd, I, Q, G, S, Tag: Copy, O, F, Owner: Copy, M, P>(
    input: credit::raw::Loan<slot::Occupied<'value, schedule::Entry<'row, stream::Key, I, 9>>, O>,
    method: &sark_http::method::Method,
    app: &S,
    next: Tag,
    ledger: &mut credit::raw::Ledger<'_, O>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: Owner,
    limits: server::Config,
    mode: &mut M,
    report: &mut P,
) -> ControlFlow<numbers::ErrorCode>
where
    I: OutputLayout<
            'd,
            HeadTag = Tag,
            BodyTag = Tag,
            BodyState = sark_core::manifold::task::response::State,
        >,
    Q: sark_core::route::Schema,
    Q::Head: sark_core::request::raw::Read<Q>,
    G: sark_core::route::guard::Guard<S>,
    O: credit::Origin,
    F: section::rules::Policy,
    M: state::Transitions<Owner>,
    P: server::app::Response<Owner>,
{
    type Next<'d, Tag, Q> = server::response::raw::Duplex<'d, Tag, RequestHead<Q>, event::Buf<'d>>;
    const {
        assert!(size_of::<I>() >= size_of::<Next<'d, Tag, Q>>());
        assert!(align_of::<I>() >= align_of::<Next<'d, Tag, Q>>());
    }
    let input = match unsafe {
        guard::<
            I,
            Q,
            event::Buf<'d>,
            (),
            Tag,
            G,
            S,
            O,
            F,
            event::Retirement,
            Owner,
            M,
            P,
            9,
            true,
            false,
            true,
        >(input, method, app, ledger, connection, owner, mode, report)
    } {
        Ok(input) => input,
        Err(control) => return control,
    };
    let mut root = core::mem::ManuallyDrop::new(input.into_uninit());
    let metadata = root
        .as_mut_ptr()
        .cast::<schedule::Entry<'row, stream::Key, I, 9>>();
    let mut row = unsafe { metadata.as_ptr().read() };
    let target = row.as_mut_ptr().cast::<Next<'d, Tag, Q>>();
    let previous =
        target.cast::<server::response::raw::Duplex<'d, Tag, ParsedHead<Q>, event::Buf<'d>>>();
    let head = unsafe { core::ptr::addr_of!((*previous.as_ptr()).head).read() };
    let head = <Q::Head as sark_core::request::raw::Read<Q>>::project(head);
    let length = unsafe { core::ptr::addr_of!((*previous.as_ptr()).content_length).read() };
    unsafe {
        core::ptr::copy(
            core::ptr::addr_of!((*previous.as_ptr()).body),
            core::ptr::addr_of_mut!((*target.as_ptr()).body),
            1,
        );
        core::ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
        core::ptr::addr_of_mut!((*target.as_ptr()).content_length).write(length);
        core::ptr::addr_of_mut!((*target.as_ptr()).tag).write(next);
    }
    let call = identify(owner, row.key());
    row.move_to_back(if connection.output().len() >= limits.max_outbound_bytes {
        o3::depot::array::Index::at::<4>()
    } else {
        o3::depot::array::Index::at::<0>()
    });
    state::Transitions::ready(mode, call);
    ControlFlow::Continue(())
}
