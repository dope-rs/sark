use crate::{
    block::Plan,
    conn::{DataBlock, event, machine::streams},
    server::{
        app::{Response, respond},
        response,
        task::{
            self, identify,
            input::{reject, write},
            timers::Transitions,
        },
    },
    stream,
};
use dope::core::driver::route::Identity;
use dope::manifold::network::listener::conn;
use o3::{buffer::hold, depot::queue::indexed::lanes::entry, mem::slot};
use sark_core::{
    life::{self, exchange, owners},
    manifold::{
        schedule::{ControlTurn, DataTurn, WorkClass},
        stream::Boundary,
        task::{Fixed, response::State},
    },
};
use sark_http::{
    owner::{Change, Effect, cause},
    payload::response::dispatch,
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
    const LIVE: bool,
    const HEAD: bool,
    const TAGGED: bool,
> {
    row: mem::ManuallyDrop<entry::raw::Slot<'row, stream::Key, I, N, LIVE>>,
    lifetime: PhantomData<&'d ()>,
}

impl<
    'row,
    'd,
    I: task::raw::Incoming<'d>,
    const N: usize,
    const LIVE: bool,
    const HEAD: bool,
    const TAGGED: bool,
> Output<'row, 'd, I, N, LIVE, HEAD, TAGGED>
{
    pub fn key(&self) -> stream::Key {
        self.row.key()
    }

    pub(in crate::server) fn into_row(self) -> entry::raw::Slot<'row, stream::Key, I, N, LIVE> {
        let mut this = mem::ManuallyDrop::new(self);
        unsafe { mem::ManuallyDrop::take(&mut this.row) }
    }

    pub fn retain(self) -> entry::raw::Slot<'row, stream::Key, I, N, true> {
        // SAFETY: This exclusively held row still contains its initialized output.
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
    I: task::raw::Incoming<'d>,
    const N: usize,
    const LIVE: bool,
    const HEAD: bool,
    const TAGGED: bool,
> Drop for Output<'_, 'd, I, N, LIVE, HEAD, TAGGED>
{
    fn drop(&mut self) {
        // SAFETY: The exclusive vacancy retains the allocation through native payload Drop.
        let mut vacant = unsafe { mem::ManuallyDrop::take(&mut self.row) }.into_uninit();
        let pointer = vacant.as_mut_ptr();
        unsafe {
            if HEAD {
                response::raw::HeadLayout::<'d, I::HeadTag>::head::<I>(pointer)
                    .as_ptr()
                    .drop_in_place();
            } else {
                let body = pointer
                    .cast::<response::raw::BodyLayout<'d, I::BodyTag, I::BodyState>>()
                    .as_ptr();
                ptr::addr_of_mut!((*body).pending).drop_in_place();
                ptr::addr_of_mut!((*body).state).drop_in_place();
            }
        }
    }
}

impl<'row, 'd, I: task::raw::Incoming<'d>, const N: usize, const LIVE: bool, const HEAD: bool>
    Output<'row, 'd, I, N, LIVE, HEAD, true>
{
    /// # Safety
    /// The selected complete Head or Body is this exact row's initialized variant.
    pub unsafe fn selected(row: entry::raw::Slot<'row, stream::Key, I, N, LIVE>) -> Self {
        Self {
            row: mem::ManuallyDrop::new(row),
            lifetime: PhantomData,
        }
    }
}

impl<'row, 'd, I: task::raw::Incoming<'d>, const N: usize, const LIVE: bool>
    Output<'row, 'd, I, N, LIVE, true, false>
{
    /// # Safety
    /// Every previous owner and loan in this original row has ended.
    pub(in crate::server) unsafe fn empty(
        mut row: entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
        outcome: life::Outcome,
    ) -> Self {
        let dest = unsafe { response::raw::HeadLayout::<I::HeadTag>::head::<I>(row.as_mut_ptr()) };
        let target = response::Head::new(
            unsafe { slot::raw::Vacant::new(&mut *dest.as_ptr().cast::<mem::MaybeUninit<_>>()) },
            State::Complete(outcome),
            response::Count::Pending,
        );
        target.into_uninit();
        unsafe { Self::initialized(row) }
    }

    /// # Safety
    /// The final native Head is initialized; all prior input fields and loans ended.
    pub unsafe fn initialized(row: entry::raw::Slot<'row, stream::Key, I, N, LIVE>) -> Self {
        const {
            assert!(size_of::<I>() >= size_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
            assert!(align_of::<I>() >= align_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
        }
        Self {
            row: mem::ManuallyDrop::new(row),
            lifetime: PhantomData,
        }
    }
}

impl<'row, 'd, I: task::raw::Incoming<'d>, const N: usize, const LIVE: bool, const TAGGED: bool>
    Output<'row, 'd, I, N, LIVE, true, TAGGED>
{
    pub(in crate::server) fn head(&mut self) -> &mut response::Head<'d> {
        unsafe {
            response::raw::HeadLayout::<I::HeadTag>::head::<I>(self.row.as_mut_ptr()).as_mut()
        }
    }

    pub(in crate::server) fn into_body(self) -> Output<'row, 'd, I, N, LIVE, false, false> {
        use response::raw::{BodyLayout, HeadLayout};
        const {
            assert!(!mem::needs_drop::<State>());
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
                    + offset_of!(response::Head<'d>, pending)
                    == offset_of!(BodyLayout<'d, I::BodyTag, I::BodyState>, pending)
            );
            assert!(
                offset_of!(HeadLayout<'d, I::HeadTag>, head)
                    + offset_of!(response::Head<'d>, state)
                    == offset_of!(BodyLayout<'d, I::BodyTag, I::BodyState>, state)
            );
        }
        Output {
            row: mem::ManuallyDrop::new(self.into_row()),
            lifetime: PhantomData,
        }
    }
}

impl<'d, I: task::raw::Incoming<'d>, const N: usize, const LIVE: bool, const TAGGED: bool>
    Output<'_, 'd, I, N, LIVE, false, TAGGED>
{
    pub(in crate::server) fn pending(&mut self) -> &mut response::raw::Pending<'d> {
        unsafe {
            let body = self
                .row
                .as_mut_ptr()
                .cast::<response::raw::BodyLayout<'d, I::BodyTag, I::BodyState>>()
                .as_ptr();
            &mut *ptr::addr_of_mut!((*body).pending)
        }
    }
}

impl<'d, I: task::raw::Incoming<'d>, const N: usize> Output<'_, 'd, I, N, true, true, true> {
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
        M: life::Mode<C, stream::Key, Observer: Transitions>,
        P: task::raw::Diagnostics<C, M, E, TASK>,
        T: super::End<'d, C>,
    {
        let key = self.key();
        let call = identify(owner, key);
        let (writer, progress) = match streams::Writer::resume(carrier.borrow(), key) {
            Ok(value) => value,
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
            write::raw::head::<_, E, _, _, _, _, N, true, true, TASK, false>(
                self, writer, progress, owner, end, mode, report,
            )
        }
    }
}

impl<'d, I: task::raw::Incoming<'d>, const N: usize> Output<'_, 'd, I, N, true, false, true> {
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
        M: life::Mode<C, stream::Key, Observer: Transitions>,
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
            .cast::<response::raw::BodyLayout<'d, I::BodyTag, I::BodyState>>();
        let state = unsafe { &*ptr::addr_of!((*body.as_ptr()).state) };
        let end = match I::state(state) {
            State::Complete(outcome) => ControlFlow::Break(outcome),
            State::Streaming => end,
        };
        unsafe {
            write::raw::send::<_, E, _, _, _, _, N, true, true, TASK>(
                self, writer, owner, end, mode, report, None,
            )
        }
    }
}

impl<'row, 'd, I: task::raw::Incoming<'d>, const LIVE: bool>
    Output<'row, 'd, I, 9, LIVE, true, false>
{
    /// # Safety
    /// The selected row contains the initialized Fixed record for this route and reply.
    pub unsafe fn fixed<ID, M, P, Route, Reply, Tag: Copy>(
        mut row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
        carrier: streams::Egress<'_, 'd, Plan>,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> ControlTurn<DataBlock>
    where
        ID: Identity + 'd,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        'd: 'row,
        Reply: dispatch::Emit<'d, 'd, Route, Infallible, Stream = dispatch::Never>,
    {
        if !carrier.protocol().is_idle() {
            return ControlTurn::blocked(DataBlock::Egress).apply(unsafe { row.assume_init() });
        }
        let pointer = row.as_mut_ptr().cast::<Fixed<'d, Tag, Reply>>().as_ptr();
        let id = unsafe { ptr::addr_of!((*pointer).id).read() };
        let complete = unsafe { ptr::addr_of!((*pointer).output).read() };
        unsafe { Self::complete::<ID, M, P, Route, Reply>(row, id, complete, carrier, turn) }
    }

    pub(in crate::server) unsafe fn complete<ID, M, P, Route, Reply>(
        row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
        id: Id<'d>,
        value: Reply,
        mut carrier: streams::Egress<'_, 'd, Plan>,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> ControlTurn<DataBlock>
    where
        ID: Identity + 'd,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        Reply: dispatch::Emit<'d, 'd, Route, Infallible, Stream = dispatch::Never>,
    {
        use dispatch::Emit;
        use response::encode::raw::Encoder;
        let key = row.key();
        let call = identify(turn.owner, key);
        let mut output = unsafe { Self::empty(row, life::Outcome::Completed) };
        let encoder = unsafe {
            Encoder::<_, M, (), conn::Id<'d, ID>, true>::new(
                (carrier.borrow(), key),
                output.head(),
                Some(id),
                (),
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
                            LIVE,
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
            write::raw::commit::<_, event::Retirement, _, _, _, _, 9, LIVE, false, true, false>(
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

impl<'row, 'd, I: task::raw::Incoming<'d>> Output<'row, 'd, I, 9, true, false, true> {
    /// # Safety
    /// The selected End case is payload-free and belongs to this admitted stream.
    pub unsafe fn end<C: Copy, M, P>(
        row: entry::raw::Slot<'row, stream::Key, I, 9, true>,
        mut carrier: streams::Egress<'_, 'd, Plan>,
        owner: C,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<DataBlock>
    where
        M: life::Mode<C, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<C, stream::Key>>,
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
            Ok(ControlFlow::Continue(_)) => match writer.finish() {
                Ok(()) => {
                    call.retire(mode, life::Outcome::Completed);
                    row.into_uninit();
                    ControlTurn::complete()
                }
                Err(error) => {
                    row.into_uninit();
                    respond(mode, call, &error, report);
                    call.retire(mode, life::Outcome::Rejected);
                    ControlTurn::idle()
                }
            },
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
