use crate::{
    block::Plan,
    conn::{DataBlock, event, machine::streams},
    server::{
        app::respond,
        lane, response,
        task::{
            self, identify,
            input::{reject, write},
        },
    },
    stream,
};
use dope::core::driver::route::Identity;
use dope::manifold::network::listener::conn;
use o3::{buffer::hold, depot::{map::keyed::exact::phase, queue::indexed::lanes::entry}, mem::slot};
use sark_core::{
    deadline::control::Transitions,
    life::{self, owners, session::report::Report},
    manifold::{
        schedule::{ControlTurn, DataTurn, WorkClass},
        stream::Boundary,
        task::{Fixed, response::State},
    },
};
use sark_http::{
    owner::{Change, Effect, cause},
    payload::response::dispatch::{self, route::PolicyOf},
    request::Id,
};
use std::{
    convert::Infallible,
    marker::PhantomData,
    mem::{self, offset_of},
    ops::ControlFlow,
    ptr,
};

pub struct Output<
    'row,
    'd,
    I: task::raw::Incoming<'d>,
    const N: usize,
    Stage: entry::raw::Phase,
    const HEAD: bool,
    const TAGGED: bool,
> {
    row: mem::ManuallyDrop<entry::raw::Slot<'row, stream::Key, I, N, Stage>>,
    lifetime: PhantomData<&'d ()>,
}

impl<
    'row,
    'd,
    I: task::raw::Incoming<'d>,
    const N: usize,
    Stage: entry::raw::Phase,
    const HEAD: bool,
    const TAGGED: bool,
> Output<'row, 'd, I, N, Stage, HEAD, TAGGED>
{
    pub fn key(&self) -> stream::Key {
        self.row.key()
    }

    pub(in crate::server) fn into_row(self) -> entry::raw::Slot<'row, stream::Key, I, N, Stage> {
        let mut this = mem::ManuallyDrop::new(self);
        unsafe { mem::ManuallyDrop::take(&mut this.row) }
    }

    pub fn retain(self) -> entry::raw::Slot<'row, stream::Key, I, N, phase::Occupied> {
        // SAFETY: This exclusively held row still contains its initialized output.
        let mut row = self.into_row();
        if !TAGGED {
            unsafe {
                row.as_mut_ptr().cast::<I::Tag>().as_ptr().write(if HEAD {
                    I::HEAD
                } else {
                    I::BODY
                });
            }
        }
        unsafe { row.assume_init() }
    }
}

impl<
    'd,
    I: task::raw::Incoming<'d>,
    const N: usize,
    Stage: entry::raw::Phase,
    const HEAD: bool,
    const TAGGED: bool,
> Drop for Output<'_, 'd, I, N, Stage, HEAD, TAGGED>
{
    fn drop(&mut self) {
        // SAFETY: The exclusive vacancy retains the allocation through native payload Drop.
        let mut vacant = unsafe { mem::ManuallyDrop::take(&mut self.row) }.into_uninit();
        let pointer = vacant.as_mut_ptr();
        unsafe {
            if HEAD {
                response::raw::HeadLayout::<'d, I::Tag>::head::<I>(pointer)
                    .as_ptr()
                    .drop_in_place();
            } else {
                let body = pointer
                    .cast::<response::raw::BodyLayout<'d, I::Tag, I::BodyState>>()
                    .as_ptr();
                ptr::addr_of_mut!((*body).pending).drop_in_place();
                ptr::addr_of_mut!((*body).state).drop_in_place();
            }
        }
    }
}

impl<'row, 'd, I: task::raw::Incoming<'d>, const N: usize, Stage: entry::raw::Phase, const HEAD: bool>
    Output<'row, 'd, I, N, Stage, HEAD, true>
{
    /// # Safety
    /// The selected complete Head or Body is this exact row's initialized variant.
    pub unsafe fn selected(row: entry::raw::Slot<'row, stream::Key, I, N, Stage>) -> Self {
        Self {
            row: mem::ManuallyDrop::new(row),
            lifetime: PhantomData,
        }
    }
}

impl<'row, 'd, I: task::raw::Incoming<'d>, const N: usize, Stage: entry::raw::Phase>
    Output<'row, 'd, I, N, Stage, true, false>
{
    /// # Safety
    /// Every previous owner and loan in this original row has ended.
    pub(in crate::server) unsafe fn empty(
        mut row: entry::raw::Slot<'row, stream::Key, I, N, Stage>,
        outcome: life::Outcome,
    ) -> Self {
        let dest = unsafe { response::raw::HeadLayout::<I::Tag>::head::<I>(row.as_mut_ptr()) };
        let target = response::Head::new(
            unsafe { slot::raw::Adopt::vacant(dest.as_ptr()) },
            State::Complete(outcome),
            response::Count::Pending,
        );
        target.into_uninit();
        unsafe { Self::initialized(row) }
    }

    /// # Safety
    /// The final native Head is initialized; all prior input fields and loans ended.
    pub unsafe fn initialized(row: entry::raw::Slot<'row, stream::Key, I, N, Stage>) -> Self {
        const {
            assert!(size_of::<I>() >= size_of::<response::raw::HeadLayout<'d, I::Tag>>());
            assert!(align_of::<I>() >= align_of::<response::raw::HeadLayout<'d, I::Tag>>());
        }
        Self {
            row: mem::ManuallyDrop::new(row),
            lifetime: PhantomData,
        }
    }
}

impl<'row, 'd, I: task::raw::Incoming<'d>, const N: usize, Stage: entry::raw::Phase, const TAGGED: bool>
    Output<'row, 'd, I, N, Stage, true, TAGGED>
{
    pub(in crate::server) fn head(&mut self) -> &mut response::Head<'d> {
        unsafe { response::raw::HeadLayout::<I::Tag>::head::<I>(self.row.as_mut_ptr()).as_mut() }
    }

    pub(in crate::server) fn into_body(self) -> Output<'row, 'd, I, N, Stage, false, false> {
        use response::raw::{BodyLayout, HeadLayout};
        const {
            assert!(!mem::needs_drop::<State>());
            assert!(
                size_of::<HeadLayout<'d, I::Tag>>()
                    >= size_of::<BodyLayout<'d, I::Tag, I::BodyState>>()
            );
            assert!(
                align_of::<HeadLayout<'d, I::Tag>>()
                    >= align_of::<BodyLayout<'d, I::Tag, I::BodyState>>()
            );
            assert!(
                offset_of!(HeadLayout<'d, I::Tag>, head) + offset_of!(response::Head<'d>, pending)
                    == offset_of!(BodyLayout<'d, I::Tag, I::BodyState>, pending)
            );
            assert!(
                offset_of!(HeadLayout<'d, I::Tag>, head) + offset_of!(response::Head<'d>, state)
                    == offset_of!(BodyLayout<'d, I::Tag, I::BodyState>, state)
            );
        }
        Output {
            row: mem::ManuallyDrop::new(self.into_row()),
            lifetime: PhantomData,
        }
    }
}

impl<'d, I: task::raw::Incoming<'d>, const N: usize, Stage: entry::raw::Phase, const TAGGED: bool>
    Output<'_, 'd, I, N, Stage, false, TAGGED>
{
    pub(in crate::server) fn pending(&mut self) -> &mut response::raw::Pending<'d> {
        unsafe {
            let body = self
                .row
                .as_mut_ptr()
                .cast::<response::raw::BodyLayout<'d, I::Tag, I::BodyState>>()
                .as_ptr();
            &mut *ptr::addr_of_mut!((*body).pending)
        }
    }
}

impl<'d, I: task::raw::Incoming<'d>, const N: usize> Output<'_, 'd, I, N, phase::Occupied, true, true> {
    /// # Safety
    /// end identifies the same held task, or the completed outcome of this output.
    pub unsafe fn write<E, C: Copy, M, P, T, const TASK: bool>(
        mut self,
        mut carrier: streams::Egress<'_, 'd, Plan>,
        owner: C,
        end: ControlFlow<life::Outcome, T>,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<DataBlock>
    where
        E: event::Evidence,
        M: life::Mode<C, stream::Key, Observer: Transitions<stream::Key>>,
        P: task::raw::Diagnostics<C, M, E, TASK>,
        T: super::End<'d, C>,
    {
        let key = self.key();
        let call = identify(owner, key);
        let (writer, progress) = match streams::Writer::waiting(carrier.borrow(), key) {
            Ok(ready) => ready.commit(),
            Err(error) => {
                drop(self);
                let code = error.code();
                let error = report.failure(mode, call, error);
                if let ControlFlow::Continue(task) = end {
                    unsafe { task.cancel(call, mode) };
                }
                reject::raw::close::<_, _, TASK>(carrier, call, code, mode);
                drop(error);
                return ControlTurn::idle();
            }
        };
        let end = if TASK {
            match self.head().state {
                State::Complete(outcome) => ControlFlow::Break(outcome),
                State::Streaming => end,
            }
        } else {
            end
        };
        unsafe {
            write::raw::head::<_, E, _, _, _, _, N, phase::Occupied, true, TASK, false>(
                self, writer, progress, owner, end, mode, report,
            )
        }
    }
}

impl<'d, I: task::raw::Incoming<'d>, const N: usize> Output<'_, 'd, I, N, phase::Occupied, false, true> {
    /// # Safety
    /// Body owns its published nonempty Pending; end names the same held task or completed outcome.
    pub unsafe fn write<E, C: Copy, M, P, T, const TASK: bool>(
        mut self,
        mut carrier: streams::Egress<'_, 'd, Plan>,
        owner: C,
        end: ControlFlow<life::Outcome, T>,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<DataBlock>
    where
        E: event::Evidence,
        M: life::Mode<C, stream::Key, Observer: Transitions<stream::Key>>,
        P: task::raw::Diagnostics<C, M, E, TASK>,
        T: super::End<'d, C>,
    {
        let key = self.key();
        let call = identify(owner, key);
        let writer = match streams::Writer::new(carrier.borrow(), key) {
            Ok(value) => value,
            Err(error) => {
                let code = error.code();
                if TASK {
                    respond(mode, call, &error, report);
                }
                let charge = if TASK && M::ENABLED {
                    self.pending().retention()
                } else {
                    hold::Charge::default()
                };
                drop(self);
                if TASK && M::ENABLED {
                    owners::Projection::new(mode).apply(Effect::new(
                        call,
                        charge,
                        Change::StagingReleased(cause::Staging::Reset),
                    ));
                }
                let error = report.after(call, error);
                if let ControlFlow::Continue(task) = end {
                    unsafe { task.cancel(call, mode) };
                }
                reject::raw::close::<_, _, TASK>(carrier, call, code, mode);
                drop(error);
                return ControlTurn::from_step(DataTurn::Idle, WorkClass::Data);
            }
        };
        let body = self
            .row
            .as_mut_ptr()
            .cast::<response::raw::BodyLayout<'d, I::Tag, I::BodyState>>();
        let state = unsafe { &*ptr::addr_of!((*body.as_ptr()).state) };
        let end = match I::state(state) {
            State::Complete(outcome) => ControlFlow::Break(outcome),
            State::Streaming => end,
        };
        unsafe {
            write::raw::send::<_, E, _, _, _, _, N, phase::Occupied, true, TASK>(
                self, writer, owner, end, mode, report, None,
            )
        }
    }
}

impl<'row, 'd, I: task::raw::Incoming<'d>, Stage: entry::raw::Phase>
    Output<'row, 'd, I, 9, Stage, true, false>
{
    /// # Safety
    /// The selected row contains the initialized Fixed record for this route and reply.
    pub unsafe fn fixed<ID, X, Route, Reply, Tag: Copy>(
        mut row: entry::raw::Slot<'row, stream::Key, I, 9, Stage>,
        carrier: streams::Egress<'_, 'd, Plan>,
        turn: &mut task::raw::Turn<'_, '_, 'd, X>,
    ) -> ControlTurn<DataBlock>
    where
        ID: Identity + 'd,
        X: lane::Plan<'d, Conn = conn::Id<'d, ID>>,
        'd: 'row,
        Route: PolicyOf,
        Reply: dispatch::Emit<'d, 'd, Route, Infallible, Stream = dispatch::Never>,
    {
        if !carrier.protocol().is_idle() {
            return ControlTurn::blocked(DataBlock::Egress).apply(unsafe { row.assume_init() });
        }
        let pointer = row.as_mut_ptr().cast::<Fixed<'d, Tag, Reply>>().as_ptr();
        let id = unsafe { ptr::addr_of!((*pointer).id).read() };
        let complete = unsafe { ptr::addr_of!((*pointer).output).read() };
        unsafe { Self::complete::<ID, X, Route, Reply>(row, id, complete, carrier, turn) }
    }

    pub(in crate::server) unsafe fn complete<ID, X, Route, Reply>(
        row: entry::raw::Slot<'row, stream::Key, I, 9, Stage>,
        id: Id<'d>,
        value: Reply,
        mut carrier: streams::Egress<'_, 'd, Plan>,
        turn: &mut task::raw::Turn<'_, '_, 'd, X>,
    ) -> ControlTurn<DataBlock>
    where
        ID: Identity + 'd,
        X: lane::Plan<'d, Conn = conn::Id<'d, ID>>,
        Route: PolicyOf,
        Reply: dispatch::Emit<'d, 'd, Route, Infallible, Stream = dispatch::Never>,
    {
        use dispatch::Emit;
        use response::encode::raw::Encoder;
        let key = row.key();
        let call = identify(turn.owner, key);
        let mut output = unsafe { Self::empty(row, life::Outcome::Completed) };
        let encoder = unsafe {
            Encoder::<_, X::Mode, (), X::Conn, Route, true>::new(
                (carrier.borrow(), key),
                output.head(),
                Some(id),
                (),
                turn.clock,
                turn.now.into(),
            )
        };
        let (prepared, _) =
            match <Reply as Emit<'d, 'd, Route, Infallible>>::consume(value, encoder) {
                Ok(Ok(parts)) => parts,
                Ok(Err((writer, error))) => {
                    return unsafe {
                        write::raw::head::<
                            _,
                            event::Retirement,
                            _,
                            _,
                            _,
                            Infallible,
                            9,
                            Stage,
                            false,
                            true,
                            false,
                        >(
                            output,
                            writer,
                            Err(error),
                            turn.owner,
                            ControlFlow::Break(life::Outcome::Completed),
                            turn.mode,
                            turn.report,
                        )
                    };
                }
                Err(error) => {
                    drop(output);
                    let code = error.code();
                    respond(turn.mode, call, &error, turn.report);
                    reject::raw::close::<_, _, true>(carrier, call, code, turn.mode);
                    return ControlTurn::idle();
                }
            };
        unsafe {
            write::raw::commit::<_, event::Retirement, _, _, _, _, 9, Stage, false, true>(
                output,
                prepared,
                None,
                turn.owner,
                life::Outcome::Completed,
                turn.mode,
                turn.report,
            )
        }
    }
}

impl<'row, 'd, I: task::raw::Incoming<'d>> Output<'row, 'd, I, 9, phase::Occupied, false, true> {
    /// # Safety
    /// The selected End case is payload-free and belongs to this admitted stream.
    pub unsafe fn end<C: Copy, M, P>(
        row: entry::raw::Slot<'row, stream::Key, I, 9, phase::Occupied>,
        mut carrier: streams::Egress<'_, 'd, Plan>,
        owner: C,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<DataBlock>
    where
        M: life::Mode<C, stream::Key, Observer: Transitions<stream::Key>>,
        P: Report<C, stream::Key, crate::conn::Error>,
    {
        let key = row.key();
        let call = identify(owner, key);
        let mut writer = match streams::Writer::new(carrier.borrow(), key) {
            Ok(writer) => writer,
            Err(error) => {
                row.into_uninit();
                let code = error.code();
                respond(mode, call, &error, report);
                reject::raw::close::<_, _, true>(carrier, call, code, mode);
                return ControlTurn::idle();
            }
        };
        match writer.send_parts(&[], &[], Boundary::End, streams::Limit::QUANTUM) {
            Ok(ControlFlow::Break(block)) => ControlTurn::blocked(block).apply(row),
            Ok(ControlFlow::Continue(_)) => {
                writer.finish();
                call.retire(mode, life::Outcome::Completed);
                row.into_uninit();
                ControlTurn::complete()
            }
            Err(error) => {
                row.into_uninit();
                let code = error.code();
                respond(mode, call, &error, report);
                if let Some(retired) = writer.reset::<event::Retirement>(code) {
                    retired.release(mode, owner, cause::Staging::Reset);
                }
                call.retire(mode, life::Outcome::Rejected);
                ControlTurn::idle()
            }
        }
    }
}
