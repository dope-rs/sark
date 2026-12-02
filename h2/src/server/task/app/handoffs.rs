use std::pin;

use crate::{
    frame::numbers,
    server::{self, state, task::*},
    stream,
};
use dope::core::driver::schedule::{
    app,
    ready::task::owner::{Owner, Scope},
};
use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use sark_core::{
    life::{self, owners},
    manifold::schedule,
};
use sark_http::{field::metadata::section::rules, owner::cause};

pub struct Completion<'a, 'd, ID: Identity + 'd, Task, R: RequestTypes<'d>, M, P, F: rules::Policy>
{
    pub(in crate::server::task) tasks: &'a mut registry::Table,
    pub(in crate::server::task) connection: conn::Id<'d, ID>,
    pub(in crate::server::task) task_index: &'a mut registry::Index<Task>,
    pub(in crate::server::task) state: &'a mut Requests<'d, R, 9>,
    pub(in crate::server::task) carrier: &'a mut crate::conn::machine::Connection<
        'd,
        crate::ServerRole,
        F,
        o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
    >,
    pub(in crate::server::task) limits: server::Config,
    pub(in crate::server::task) mode: &'a mut M,
    pub(in crate::server::task) report: &'a mut P,
}

impl<'a, 'd, ID: Identity + 'd, Task, R: RequestTypes<'d>, M, P, F>
    Completion<'a, 'd, ID, Task, R, M, P, F>
where
    ID: Identity + 'd,
    M: state::Transitions<conn::Id<'d, ID>>,
    P: crate::server::app::Response<conn::Id<'d, ID>>,
    F: rules::Policy,
{
    pub fn scope(&self) -> Scope<Target<'d, ID>> {
        Scope::Exact(Owner::from(self.connection))
    }

    pub fn drive<'brand, 'turn, Flat>(
        &mut self,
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
        work: app::Work<'turn, 'd>,
        driver: &mut dope::core::driver::Local<'d>,
    ) -> (sark_core::manifold::server::drain::Progress, bool)
    where
        Flat: Queued<'d, ID, R>,
    {
        use dope::core::executor::task::storage::fixed::schedule::result::Selection;

        let mut progress = sark_core::manifold::server::drain::Progress::default();
        let mut published = false;
        loop {
            let flow = {
                let mut scope = tasks.as_mut().scope();
                let item = match scope.as_mut().select(self.scope(), work) {
                    Selection::Idle => break,
                    Selection::Yielded => {
                        progress.exhaust();
                        break;
                    }
                    Selection::Ready(item) => item,
                };
                let (selected, context, permit) = item.into_parts(driver);
                let (flow, turn) =
                    Flat::poll_selected(selected, context, permit, quotas, self, &mut published);
                self.state.requests.account(turn);
                flow
            };
            progress.record();
            if matches!(flow, app::step::Flow::Yield) {
                break;
            }
        }
        (progress, published)
    }
}

impl<'a, 'd, ID, Task, R: RequestTypes<'d>, M, P, F> Completion<'a, 'd, ID, Task, R, M, P, F>
where
    ID: Identity + 'd,
    M: state::Transitions<conn::Id<'d, ID>>,
    P: crate::server::app::Response<conn::Id<'d, ID>>,
    F: rules::Policy,
{
    fn queued_flow(
        queue: pin::Pin<
            &dope::core::executor::task::storage::fixed::schedule::queue::Owned<'d, Target<'d, ID>>,
        >,
        owner: conn::Id<'d, ID>,
        requeue: bool,
    ) -> app::step::Flow {
        if requeue
            || !matches!(
                queue.readiness(Scope::Exact(Owner::from(owner))),
                dope::core::executor::task::storage::fixed::schedule::queue::Wake::Idle,
            )
        {
            app::step::Flow::Batch
        } else {
            app::step::Flow::Yield
        }
    }

    fn pending<
        Flat,
        V: dope::core::executor::task::storage::fixed::schedule::selected::Variant<Flat>,
    >(
        &mut self,
        mut selected: o3::mem::Lease<
            dope::core::executor::task::storage::fixed::schedule::selected::State<
                '_,
                'd,
                Flat,
                Target<'d, ID>,
                Target<'d, ID>,
                V,
            >,
            o3::mem::lease::Open,
        >,
        requeue: bool,
    ) -> (
        app::step::Flow,
        schedule::ControlTurn<crate::conn::DataBlock>,
    ) {
        let queue = selected.parts_mut().0.owners();
        let mut entry = if requeue {
            selected.into_parts().0.enqueue()
        } else {
            selected.into_parts().0.idle()
        };
        let target = *entry.target();
        drop(entry);
        if M::ENABLED && self.task_index.get(target.stream()).is_some() {
            self.mode.observe(life::Event::TaskPollPending(identify(
                self.connection,
                target.stream(),
            )));
        }
        (
            Self::queued_flow(queue, self.connection, requeue),
            schedule::ControlTurn::idle(),
        )
    }

    /// # Safety
    /// The tag names this Incoming's exact fixed output product. A supplied
    /// request vacancy belongs to the same selected task stream.
    pub unsafe fn poll_fixed<
        'plane,
        'call,
        'turn,
        Flat,
        Future,
        Case: Copy,
        Tag: Copy,
        Route,
        V,
        const N: usize,
    >(
        &mut self,
        mut selected: o3::mem::Lease<
            dope::core::executor::task::storage::fixed::schedule::selected::State<
                'plane,
                'd,
                Flat,
                Target<'d, ID>,
                Target<'d, ID>,
                Case,
            >,
            o3::mem::lease::Open,
        >,
        mut context: dope::core::executor::task::Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        quota: [&mut u32; N],
        fixed_tag: Tag,
        published: &mut bool,
    ) -> (
        app::step::Flow,
        schedule::ControlTurn<crate::conn::DataBlock>,
    )
    where
        'd: 'call,
        'turn: 'call,
        Future: dope::core::executor::task::Fiber<'d, Output = V>,
        R::Incoming: OutputLayout<'d>,
        V: sark_http::payload::response::dispatch::Response<
                'd,
                'd,
                Route,
                Infallible,
                Stream = sark_http::payload::response::dispatch::Never,
            >,
        Case: dope::core::executor::task::storage::fixed::schedule::selected::Variant<
                Flat,
                Value = sark_core::manifold::task::Future<'d, Case, Future>,
            >,
    {
        const {
            assert!(N <= 1);
            assert!(
                core::mem::size_of::<R::Incoming>()
                    >= core::mem::size_of::<
                        sark_core::manifold::task::Fixed<'d, Tag, Future::Output>,
                    >()
            );
            assert!(
                core::mem::align_of::<R::Incoming>()
                    >= core::mem::align_of::<
                        sark_core::manifold::task::Fixed<'d, Tag, Future::Output>,
                    >()
            );
        }
        let (request, output) = {
            let mut value = selected.parts_mut().0.value();
            let request = value.as_ref().get_ref().id;
            // SAFETY: this typed product owns the same pinned Future field.
            let future = unsafe { value.as_mut().map_unchecked_mut(|value| &mut value.future) };
            let (output, _) = unsafe {
                dope::core::executor::task::context::raw::poll(future, context.admitted(permit))
            };
            (request, output)
        };
        let requeue = context.take_requeue();
        drop(context);
        let output = match output {
            std::task::Poll::Pending => return self.pending(selected, requeue),
            std::task::Poll::Ready(output) => output,
        };
        let queue = selected.parts_mut().0.owners();
        let stream = selected.parts_mut().0.target().stream();
        let binding = self.tasks.entry(self.task_index, stream);
        let target = selected.into_parts().0.discard();
        for remaining in quota {
            *remaining += 1;
        }
        *published = true;
        let Some(binding) = binding else {
            drop(output);
            return (
                Self::queued_flow(queue, self.connection, false),
                schedule::ControlTurn::idle(),
            );
        };
        binding.discard();

        // Only the stream Head publisher marks a target reported; this selected
        // fixed Future has no such transition before its sole completion.
        let call = identify(self.connection, target.stream());
        self.mode.observe(life::Event::TaskPollReady(call));
        let blocked = (self.carrier.output().len() >= self.limits.max_outbound_bytes)
            .then_some(crate::conn::DataBlock::Egress);
        let mut vacant = match {
            let requests: &mut schedule::Records<stream::Key, R::Incoming, 9> =
                &mut self.state.requests;
            requests.try_vacant(stream, ())
        } {
            Ok((vacant, ())) => vacant,
            Err(failure) => {
                drop(output);
                self.state.retire_row::<_, _, _, true, false>(
                    self.carrier,
                    self.connection,
                    stream,
                    self.mode,
                    rejected(failure),
                );
                call.retire(self.mode, life::Outcome::Rejected);
                return (app::step::Flow::Yield, schedule::ControlTurn::idle());
            }
        };
        if blocked.is_none() && self.carrier.streams().headers().is_ready() {
            state::Transitions::ready(self.mode, call);
            let turn = unsafe {
                super::drive::consume_fixed::<R::Incoming, Route, V, _, _, _, _, false>(
                    vacant,
                    request,
                    output,
                    self.carrier,
                    self.connection,
                    self.mode,
                    self.report,
                )
            };
            return (Self::queued_flow(queue, self.connection, false), turn);
        }
        // Only an actual output wait stores this completed value.
        let pointer = vacant
            .as_mut_ptr()
            .cast::<sark_core::manifold::task::Fixed<'d, Tag, Future::Output>>();
        unsafe {
            pointer.as_ptr().write(sark_core::manifold::task::Fixed {
                tag: fixed_tag,
                id: request,
                output,
            })
        };
        let incoming = unsafe { vacant.assume_init() };
        let turn = match blocked {
            Some(blocked) => schedule::ControlTurn::from_step(
                schedule::DataTurn::Blocked(blocked),
                schedule::WorkClass::Control,
            ),
            None => schedule::ControlTurn::blocked(crate::conn::DataBlock::Egress),
        }
        .apply(incoming);
        state::Transitions::ready(self.mode, call);
        (Self::queued_flow(queue, self.connection, false), turn)
    }
}

impl<'a, 'd, ID, Task, R: RequestTypes<'d>, M, P, F> Completion<'a, 'd, ID, Task, R, M, P, F>
where
    ID: Identity + 'd,
    M: state::Transitions<conn::Id<'d, ID>>,
    P: crate::server::app::Response<conn::Id<'d, ID>>,
    F: rules::Policy,
{
    /// # Safety
    /// NativeTag names the original Incoming control variant for this route.
    pub unsafe fn poll_stream<
        'plane,
        'call,
        'turn,
        Flat,
        Future,
        Case: Copy,
        HeadCase: Copy,
        NativeTag: Copy,
        Route,
        const N: usize,
    >(
        &mut self,
        mut selected: o3::mem::Lease<
            dope::core::executor::task::storage::fixed::schedule::selected::State<
                'plane,
                'd,
                Flat,
                Target<'d, ID>,
                Target<'d, ID>,
                Case,
            >,
            o3::mem::lease::Open,
        >,
        mut context: dope::core::executor::task::Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        head_tag: HeadCase,
        task_tag: NativeTag,
        quota: [&mut u32; N],
        published: &mut bool,
    ) -> (
        app::step::Flow,
        schedule::ControlTurn<crate::conn::DataBlock>,
    )
    where
        'd: 'call,
        'turn: 'call,
        Future: dope::core::executor::task::Fiber<'d>,
        R::Incoming: OutputLayout<'d>,
        HeadCase: ConsumeHead<'d, Flat, Route, N, Completed = Future::Output>,
        Case: dope::core::executor::task::storage::fixed::schedule::selected::Variant<
                Flat,
                Value = sark_core::manifold::task::Future<'d, Case, Future>,
            >,
    {
        const {
            assert!(N <= 1);
        }
        let (request, output) = {
            let mut value = selected.parts_mut().0.value();
            let request = value.as_ref().get_ref().id;
            // SAFETY: this typed product owns the same pinned Future field.
            let future = unsafe { value.as_mut().map_unchecked_mut(|value| &mut value.future) };
            let (output, _) = unsafe {
                dope::core::executor::task::context::raw::poll(future, context.admitted(permit))
            };
            (request, output)
        };
        let output = match output {
            std::task::Poll::Pending => {
                let requeue = context.take_requeue();
                drop(context);
                return self.pending(selected, requeue);
            }
            std::task::Poll::Ready(output) => output,
        };
        let queue = selected.parts_mut().0.owners();
        let stream = selected.parts_mut().0.target().stream();
        // End the original Future before Context while keeping its final vacancy.
        let task_slot = unsafe { selected.into_parts().0.clear() };
        let _ = context.take_requeue();
        drop(context);
        *published = true;
        let Some(binding) = self.tasks.entry(self.task_index, stream) else {
            drop(
                task_slot
                    .write::<HeadCase>(sark_core::manifold::task::Head {
                        tag: head_tag,
                        completed: output,
                        id: request,
                    })
                    .idle(),
            );
            return (
                Self::queued_flow(queue, self.connection, false),
                schedule::ControlTurn::idle(),
            );
        };
        let blocked = (self.carrier.output().len() >= self.limits.max_outbound_bytes
            || !self.carrier.streams().headers().is_ready())
        .then_some(crate::conn::DataBlock::Egress);
        let mut vacant = match {
            let requests: &mut schedule::Records<stream::Key, R::Incoming, 9> =
                &mut self.state.requests;
            requests.try_vacant(stream, ())
        } {
            Ok((vacant, ())) => vacant,
            Err(failure) => {
                self.state.retire_row::<_, _, _, true, false>(
                    self.carrier,
                    self.connection,
                    stream,
                    self.mode,
                    rejected(failure),
                );
                binding.discard();
                // Preserve detach before the completed value's destructor.
                let _ = task_slot
                    .write::<HeadCase>(sark_core::manifold::task::Head {
                        tag: head_tag,
                        completed: output,
                        id: request,
                    })
                    .idle()
                    .discard();
                for remaining in quota {
                    *remaining += 1;
                }
                let call = identify(self.connection, stream);
                // This Future's sole Head has not been published/reported.
                self.mode.observe(life::Event::TaskCancelled(call));
                call.retire(self.mode, life::Outcome::Rejected);
                return (app::step::Flow::Yield, schedule::ControlTurn::idle());
            }
        };
        if blocked.is_none() {
            let call = identify(self.connection, stream);
            self.mode.observe(life::Event::TaskPollReady(call));
            state::Transitions::ready(self.mode, call);
            // The selected Head and registry loan continue directly into response
            // consumption. No Task marker or Completed-tag selection is issued.
            let turn = unsafe {
                <HeadCase as ConsumeHead<'d, Flat, Route, N>>::consume(
                    task_slot,
                    request,
                    output,
                    binding,
                    vacant,
                    quota,
                    self.carrier,
                    self.connection,
                    self.mode,
                    self.report,
                )
            };
            return (Self::queued_flow(queue, self.connection, false), turn);
        }
        // Only pressure stores the completed value in the same final task slot.
        let current = task_slot.write::<HeadCase>(sark_core::manifold::task::Head {
            tag: head_tag,
            completed: output,
            id: request,
        });
        let mut entry = current.idle();
        unsafe {
            vacant
                .as_mut_ptr()
                .as_ptr()
                .cast::<NativeTag>()
                .write(task_tag);
        }
        let incoming = unsafe { vacant.assume_init() };
        let turn = schedule::ControlTurn::from_step(
            blocked.map_or(
                schedule::DataTurn::Progress(schedule::WorkClass::Control),
                schedule::DataTurn::Blocked,
            ),
            schedule::WorkClass::Control,
        )
        .apply(incoming);
        entry.target().reported();
        let call = identify(self.connection, stream);
        self.mode.observe(life::Event::TaskPollReady(call));
        state::Transitions::ready(self.mode, call);
        drop(binding);
        drop(entry);
        (Self::queued_flow(queue, self.connection, false), turn)
    }

    pub fn poll_head<'call, 'turn, Flat>(
        &mut self,
        selected: o3::mem::Lease<
            dope::core::executor::task::storage::fixed::schedule::selected::State<
                '_,
                'd,
                Flat,
                Target<'d, ID>,
                Target<'d, ID>,
            >,
            o3::mem::lease::Open,
        >,
        mut context: dope::core::executor::task::Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
    ) -> (
        app::step::Flow,
        schedule::ControlTurn<crate::conn::DataBlock>,
    )
    where
        'd: 'call,
        'turn: 'call,
    {
        let admission = context.admitted(permit);
        drop(admission);
        let requeue = context.take_requeue();
        drop(context);
        self.pending(selected, requeue)
    }
}

impl<'a, 'd, ID, Task, R: RequestTypes<'d>, M, P, F> Completion<'a, 'd, ID, Task, R, M, P, F>
where
    ID: Identity + 'd,
    M: state::Transitions<conn::Id<'d, ID>>,
    P: crate::server::app::Response<conn::Id<'d, ID>>,
    F: rules::Policy,
{
    /// # Safety
    /// The tags select this route's native Body and End publication variants.
    pub unsafe fn poll_body<'plane, 'call, 'turn, Flat, S, Case: Copy, Tag: Copy, const N: usize>(
        &mut self,
        mut selected: o3::mem::Lease<
            dope::core::executor::task::storage::fixed::schedule::selected::State<
                'plane,
                'd,
                Flat,
                Target<'d, ID>,
                Target<'d, ID>,
                Case,
            >,
            o3::mem::lease::Open,
        >,
        mut context: dope::core::executor::task::Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        quota: [&mut u32; N],
        body_tag: Tag,
        end_tag: Tag,
        published: &mut bool,
    ) -> (
        app::step::Flow,
        schedule::ControlTurn<crate::conn::DataBlock>,
    )
    where
        'd: 'call,
        'turn: 'call,
        S: dope::core::executor::task::Stream<'d>,
        Case: dope::core::executor::task::storage::fixed::schedule::selected::Variant<
                Flat,
                Value = sark_core::manifold::task::Body<Case, S>,
            >,
        S::Item: TryInto<sark_http::payload::response::dispatch::chunk::Chunk<'d>>,
        <S::Item as TryInto<sark_http::payload::response::dispatch::chunk::Chunk<'d>>>::Error:
            std::fmt::Debug,
    {
        use dope::core::executor::task::context::raw;
        use sark_http::owner;

        const {
            assert!(N <= 1);
        }
        let output = {
            let mut value = selected.parts_mut().0.value();
            // SAFETY: these are disjoint fields of the retained initialized Body.
            // Only stream is pinned; it stays at its original address until Drop.
            let value = unsafe { value.as_mut().get_unchecked_mut() };
            let admission = context.admitted(permit);
            if value.held {
                drop(admission);
                std::task::Poll::Pending
            } else {
                match unsafe {
                    raw::poll_next(pin::Pin::new_unchecked(&mut value.stream), admission)
                } {
                    std::task::Poll::Pending => std::task::Poll::Pending,
                    std::task::Poll::Ready(Some(item)) => {
                        value.held = true;
                        std::task::Poll::Ready(Some(item.try_into()))
                    }
                    std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
                }
            }
        };
        let requeue = context.take_requeue();
        drop(context);
        let item = match output {
            std::task::Poll::Pending => return self.pending(selected, requeue),
            std::task::Poll::Ready(item) => item,
        };
        let queue = selected.parts_mut().0.owners();
        *published = true;
        let turn = if let Some(item) = item {
            let mut entry = selected.into_parts().0.idle();
            let target = *entry.target();
            let stream = target.stream();
            let Some(binding) = self.tasks.entry(self.task_index, stream) else {
                drop(item);
                drop(entry);
                return (
                    Self::queued_flow(queue, self.connection, false),
                    schedule::ControlTurn::idle(),
                );
            };
            let chunk = match item {
                Ok(chunk) => chunk,
                Err(error) => {
                    let call = identify(self.connection, stream);
                    crate::server::runtime::app::response(self.mode, call, &error, self.report);
                    drop(error);
                    // Resuming this Source returned its preceding output row.
                    server::response::raw::retire::<_, _, _, _, true, false>(
                        self.carrier,
                        self.connection,
                        stream,
                        self.mode,
                        numbers::ErrorCode::InternalError,
                    );
                    binding.discard();
                    let _ = entry.discard();
                    for remaining in quota {
                        *remaining += 1;
                    }
                    call.retire(self.mode, life::Outcome::Rejected);
                    return (app::step::Flow::Yield, schedule::ControlTurn::idle());
                }
            };
            let blocked = (self.carrier.output().len() >= self.limits.max_outbound_bytes)
                .then_some(crate::conn::DataBlock::Egress);
            let mut vacant = match {
                let requests: &mut schedule::Records<stream::Key, R::Incoming, 9> =
                    &mut self.state.requests;
                requests.try_vacant(stream, ())
            } {
                Ok((vacant, ())) => vacant,
                Err(failure) => {
                    drop(chunk);
                    self.state.retire_row::<_, _, _, true, false>(
                        self.carrier,
                        self.connection,
                        stream,
                        self.mode,
                        rejected(failure),
                    );
                    binding.discard();
                    let _ = entry.discard();
                    for remaining in quota {
                        *remaining += 1;
                    }
                    identify(self.connection, stream).retire(self.mode, life::Outcome::Rejected);
                    return (app::step::Flow::Yield, schedule::ControlTurn::idle());
                }
            };
            let target = vacant.as_mut_ptr();
            let acquired = unsafe {
                server::response::raw::chunk::<_, Tag, conn::Id<'d, ID>, M>(target, body_tag, chunk)
            };
            let incoming = unsafe { vacant.assume_init() };
            let turn = schedule::ControlTurn::from_step(
                blocked.map_or(
                    schedule::DataTurn::Progress(schedule::WorkClass::Data),
                    schedule::DataTurn::Blocked,
                ),
                schedule::WorkClass::Data,
            )
            .apply(incoming);
            if !acquired.is_empty() {
                owners::Projection::new(self.mode).apply(owner::Effect::new(
                    identify(self.connection, stream),
                    acquired,
                    owner::Change::StagingAcquired(cause::Acquire::StreamChunk),
                ));
            }
            drop(binding);
            drop(entry);
            turn
        } else {
            let stream = selected.parts_mut().0.target().stream();
            let binding = self.tasks.entry(self.task_index, stream);
            let target = selected.into_parts().0.discard();
            for remaining in quota {
                *remaining += 1;
            }
            if let Some(binding) = binding {
                binding.discard();
                let blocked = (self.carrier.output().len() >= self.limits.max_outbound_bytes)
                    .then_some(crate::conn::DataBlock::Egress);
                let mut vacant = match {
                    let requests: &mut schedule::Records<stream::Key, R::Incoming, 9> =
                        &mut self.state.requests;
                    requests.try_vacant(target.stream(), ())
                } {
                    Ok((vacant, ())) => vacant,
                    Err(failure) => {
                        self.state.retire_row::<_, _, _, true, false>(
                            self.carrier,
                            self.connection,
                            stream,
                            self.mode,
                            rejected(failure),
                        );
                        identify(self.connection, stream)
                            .retire(self.mode, life::Outcome::Rejected);
                        return (app::step::Flow::Yield, schedule::ControlTurn::idle());
                    }
                };
                // End has no payload; Core Source and registry are already retired.
                unsafe { vacant.as_mut_ptr().as_ptr().cast::<Tag>().write(end_tag) };
                let incoming = unsafe { vacant.assume_init() };
                schedule::ControlTurn::from_step(
                    blocked.map_or(
                        schedule::DataTurn::Progress(schedule::WorkClass::Control),
                        schedule::DataTurn::Blocked,
                    ),
                    schedule::WorkClass::Control,
                )
                .apply(incoming)
            } else {
                schedule::ControlTurn::idle()
            }
        };
        (Self::queued_flow(queue, self.connection, false), turn)
    }
}
fn rejected(failure: sark_core::manifold::schedule::Insert<stream::Key, ()>) -> numbers::ErrorCode {
    use sark_core::manifold::schedule::Insert;
    match failure {
        Insert::Full { .. } => numbers::ErrorCode::EnhanceYourCalm,
        Insert::Occupied { .. } | Insert::Excluded { .. } => numbers::ErrorCode::InternalError,
    }
}
