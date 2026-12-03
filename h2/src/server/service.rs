//! Synchronous handlers compiled into the canonical HTTP/2 router path.

use std::{
    convert::Infallible,
    marker::PhantomData,
    mem::{self, ManuallyDrop, align_of, offset_of, size_of},
    ops::ControlFlow,
    pin::Pin,
    ptr::{self, NonNull},
};

use dope::core::driver::{
    self,
    route::Identity,
    schedule::{app::Work, clock, ready},
};
use dope::manifold::network::listener::conn::Id;
use o3::{
    alloc,
    buffer::{
        resident::{self, bound},
        segments,
        storage::Shared,
    },
    mem::slot,
};
use sark_core::{
    body::{self, admit, credit, flow},
    decode::{self, Decode, incoming},
    life::{
        self, exchange,
        mode::{self, Disabled},
    },
    manifold::{
        self, schedule,
        server::{Event, drain},
        stream::{Boundary, Message as _},
        task::response::State,
    },
    request::{BindError, Head, frame::proof},
    route::{self, field::query},
};
use sark_http::{
    field::{
        metadata::{
            map::record,
            packed,
            section::{self, rules, state, storage::Bytes},
        },
        text::IntError,
    },
    payload::response::dispatch,
    request::{self, Form, Source, span},
};

use crate::{
    conn::{self, config, event, machine},
    frame::numbers,
    server::{
        self, app, payload, response,
        state::Projection,
        task::{self, response::Deadline, timers},
    },
    stream,
};

/// A manual handler represented as the canonical protocol-neutral decoder.
pub struct Route<H, B> {
    handler: H,
    bound: PhantomData<fn() -> B>,
}

type Fields = Head<packed::Decoded<Bytes>>;
type BytesBody<'d> = segments::raw::Data<'d, Infallible, Infallible>;
type Open<'d> = flow::raw::Receiver<'d, body::Segmented, Infallible, Infallible>;
type Ready<'d> = flow::raw::Receiver<
    'd,
    body::Segmented,
    Infallible,
    Infallible,
    admit::Buffered,
    <body::Segmented as flow::raw::Buffer<'d>>::Parts,
>;
type Product<B> = incoming::raw::Buffered<Phase, Fields, B, ()>;
type Connection<'d, F, E> = machine::Connection<
    'd,
    crate::ServerRole,
    F,
    Shared<resident::State<'d>>,
    rules::RejectPush,
    E,
>;

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum Phase {
    Open,
    Ready,
    Status,
    Head,
    Body,
}

#[repr(C)]
pub union Incoming<'d> {
    tag: Phase,
    open: ManuallyDrop<Product<Open<'d>>>,
    ready: ManuallyDrop<Product<Ready<'d>>>,
    status: ManuallyDrop<response::raw::Status<Phase>>,
    head: ManuallyDrop<response::raw::HeadLayout<'d, Phase>>,
    body: ManuallyDrop<response::raw::BodyLayout<'d, Phase, ()>>,
}

const _: () = {
    assert!(size_of::<Incoming<'static>>() >= size_of::<Product<Open<'static>>>());
    assert!(align_of::<Incoming<'static>>() >= align_of::<Product<Open<'static>>>());
    assert!(size_of::<Incoming<'static>>() >= size_of::<Product<Ready<'static>>>());
    assert!(align_of::<Incoming<'static>>() >= align_of::<Product<Ready<'static>>>());
    assert!(offset_of!(Product<Open<'static>>, body) == offset_of!(Product<Ready<'static>>, body));
};

impl<H, B> Route<H, B> {
    pub const fn new(handler: H) -> Self {
        Self {
            handler,
            bound: PhantomData,
        }
    }
}

impl<'d, H, B> decode::Decode<'d> for Route<H, B>
where
    H: manifold::Route<H, Request = Request, Kind = dispatch::Sync, Stream<'d> = dispatch::Never>,
    B: bound::Bound + 'd,
{
    type Head = (Head<packed::Decoded>, Option<usize>);
    type Plan = rules::RetainRaw;
    type Cause = Infallible;
    type Egress = B;

    fn try_head(
        &self,
        head: state::RetainedHead<packed::Decoded, state::Selected<Self::Plan>>,
    ) -> Result<Self::Head, decode::HeadError> {
        let mut path = None;
        let mut path_len = None;
        let mut pseudo = None;
        let mut host = None;
        for (field, range) in head.fields().ranges() {
            match field.name {
                b":path" => {
                    path_len = if field.value == b"*" {
                        None
                    } else {
                        Some(
                            field
                                .value
                                .iter()
                                .position(|byte| *byte == b'?')
                                .unwrap_or(field.value.len()),
                        )
                    };
                    path = Some(range);
                }
                b":authority" => pseudo = Some(range),
                b"host" => host = Some(range),
                _ => {}
            }
        }
        let length = head
            .control()
            .content_length()
            .map(usize::try_from)
            .transpose()
            .map_err(|_| decode::HeadError::ContentLength(IntError::Overflow))?;
        // SAFETY: scan obtained every range from this exact native RetainRaw
        // head's immutable field iteration. The original owner and control
        // remain together until this conversion consumes them.
        let bound = unsafe { request::raw::Bind::try_bind(head, path, path_len, pseudo, host) }
            .map_err(|error| decode::HeadError::Bind(BindError::Layout(error)))?;
        let head = Head::try_bound(bound).map_err(decode::HeadError::Bind)?;
        Ok((head, length))
    }
}

impl Drop for Incoming<'_> {
    fn drop(&mut self) {
        unsafe {
            match self.tag {
                Phase::Open => ManuallyDrop::drop(&mut self.open),
                Phase::Ready => ManuallyDrop::drop(&mut self.ready),
                Phase::Status => ManuallyDrop::drop(&mut self.status),
                Phase::Head => ManuallyDrop::drop(&mut self.head),
                Phase::Body => ManuallyDrop::drop(&mut self.body),
            }
        }
    }
}

unsafe impl<'d> task::raw::Incoming<'d> for Incoming<'d> {
    type HeadTag = Phase;
    type BodyTag = Phase;
    type BodyState = ();
    const HEAD: Phase = Phase::Head;
    const BODY: Phase = Phase::Body;
    fn state(_: &()) -> State {
        State::Complete(life::Outcome::Completed)
    }

    fn reset<C: Copy, F, E, O, M, const LOCAL: bool, const CLOSED: bool>(
        mut input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        conn: &mut Connection<'d, F, E>,
        owner: C,
        key: stream::Key,
        mode: &mut M,
        code: numbers::ErrorCode,
    ) -> Result<(), payload::Error>
    where
        F: rules::Policy,
        E: event::Evidence,
        O: credit::Origin,
        M: life::Mode<C, stream::Key>,
    {
        let pointer = input.as_mut_ptr();
        match unsafe { pointer.cast::<Phase>().as_ptr().read() } {
            Phase::Open => {
                let input = unsafe { input.project(pointer.cast::<Product<Open<'d>>>()) };
                if let Err(error) = input
                    .release()
                    .try_abandon(ledger, &mut mode.body(exchange::Id::new(owner, key)))
                {
                    return Err(payload::Error::Body(body::Error::Credit(error)));
                }
            }
            Phase::Ready => {
                drop(unsafe { input.project(pointer.cast::<Product<Ready<'d>>>()) });
            }
            Phase::Status => {
                response::raw::retire::<_, _, _, _, LOCAL, CLOSED>(conn, owner, key, mode, code);
                drop(input.into_uninit());
                return Ok(());
            }
            Phase::Head => {
                let head = pointer.cast::<response::raw::HeadLayout<'d, Phase>>();
                let head = unsafe {
                    input.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                        (*head.as_ptr()).head
                    )))
                };
                unsafe {
                    conn.streams()
                        .release::<_, _, _, _, true, false, LOCAL, CLOSED>(
                            head, owner, key, mode, code,
                        )
                };
                return Ok(());
            }
            Phase::Body => {
                let body = pointer.cast::<response::raw::BodyLayout<'d, Phase, ()>>();
                let pending = unsafe {
                    input.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                        (*body.as_ptr()).pending
                    )))
                };
                response::raw::Pending::release::<_, _, _, _, _, LOCAL, CLOSED>(
                    pending, conn, owner, key, mode, code,
                );
                return Ok(());
            }
        }
        response::raw::retire::<_, _, _, _, LOCAL, CLOSED>(conn, owner, key, mode, code);
        Ok(())
    }
}

impl<'d, H, B> Route<H, B>
where
    H: manifold::Route<H, Request = Request, Kind = dispatch::Sync, Stream<'d> = dispatch::Never>,
    for<'value> H: manifold::Invoke<'d, H, &'value mut Option<BytesBody<'d>>, Infallible>,
    B: bound::Bound + 'd,
{
    fn begin<E, C: Copy, P>(
        &self,
        head: state::RetainedHead<
            <<Self as Decode<'d>>::Plan as section::Policy>::Block,
            state::Selected<<Self as Decode<'d>>::Plan>,
        >,
        requests: &mut task::raw::Requests<Incoming<'d>, 7>,
        conn: &mut Connection<'d, <Self as Decode<'d>>::Plan, E>,
        key: stream::Key,
        boundary: Boundary,
        owner: C,
        work: Work<'_, 'd>,
        limits: &server::Config,
        report: &mut P,
    ) -> Result<ControlFlow<numbers::ErrorCode>, conn::Error>
    where
        E: event::Evidence,
        P: app::Diagnostic<Infallible, C>,
    {
        let mode = &mut Disabled;
        let (head, length) = match self.try_head(head) {
            Ok(head) => head,
            Err(error) => {
                let (rows, account) = unsafe { requests.parts_mut() };
                if let Err(code) = unsafe {
                    response::raw::Status::<Phase>::queue::<_, (), _, _, _, 7, false>(
                        rows,
                        conn,
                        key,
                        limits.max_outbound_bytes,
                        error.status(),
                        Phase::Status,
                        &mut Disabled,
                    )
                } {
                    let code = match rows.entry(key) {
                        Some(entry) => {
                            match unsafe { Self::close(entry.into_inner(), account, conn) } {
                                Ok(()) => code,
                                Err(error) => error.code(),
                            }
                        }
                        None => code,
                    };
                    conn.streams().cancel(key, code);
                }
                return Ok(ControlFlow::Continue(()));
            }
        };
        let (rows, credit) = unsafe { requests.parts_mut() };
        unsafe {
            <Incoming<'d> as task::raw::Incoming<'d>>::start::<
                Phase,
                (),
                Request,
                body::Segmented,
                H,
                H,
                _,
                _,
                C,
                _,
                _,
                (),
                7,
                false,
            >(
                rows,
                credit,
                key,
                head.into(),
                length,
                usize::MAX,
                boundary,
                [Phase::Open, Phase::Ready],
                work,
                limits,
                conn,
                owner,
                &self.handler,
                (),
                mode,
                report,
            )
        }
    }

    unsafe fn close<F: rules::Policy, E: event::Evidence>(
        selected: schedule::Entry<'_, stream::Key, Incoming<'d>, 7>,
        account: &mut credit::raw::Account,
        conn: &mut Connection<'d, F, E>,
    ) -> Result<(), payload::Error> {
        let mut selected = mem::ManuallyDrop::new(selected);
        account.scope(|mut ledger| {
            let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let mut metadata = input.as_mut_ptr();
            let entry = unsafe { metadata.as_mut() };
            let key = entry.key();
            let pointer = NonNull::from(entry.get_mut());
            let value = unsafe { input.project(pointer) };
            let vacant = unsafe { metadata.as_ptr().read() }.into_uninit();
            let result =
                <Incoming<'d> as task::raw::Incoming<'d>>::reset::<_, _, _, _, _, false, false>(
                    value,
                    &mut ledger,
                    conn,
                    (),
                    key,
                    &mut mode::Disabled,
                    numbers::ErrorCode::NoError,
                );
            drop(vacant);
            result
        })
    }
}

unsafe impl<'d, ID, H, B> task::raw::RowSelect<'d, ID, 7, false> for Route<H, B>
where
    ID: Identity + 'd,
    H: manifold::Route<H, Request = Request, Kind = dispatch::Sync, Stream<'d> = dispatch::Never>,
    for<'value> H: manifold::Invoke<'d, H, &'value mut Option<BytesBody<'d>>, Infallible>,
    B: bound::Bound + 'd,
{
    type Incoming = Incoming<'d>;
    type Evidence = event::Ignore;
    type Registry = ();
    type Index = ();

    fn data<O: credit::Origin, F, M, P, const DATA: usize>(
        self: Pin<&mut Self>,
        mut input: credit::raw::Loan<
            slot::Occupied<'_, schedule::Entry<'_, stream::Key, Self::Incoming, 7>>,
            O,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        conn: &mut Connection<'d, F, Self::Evidence>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        _: &mut (),
        _: &mut (),
        limits: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, Id<'d, ID>, M, P>,
    ) -> schedule::ControlTurn<conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: timers::Transitions>,
        P: task::raw::Diagnostics<Id<'d, ID>, M, Self::Evidence, false>,
    {
        let owner = turn.owner;
        let mode = &mut *turn.mode;
        let pointer = unsafe { (*input.as_mut_ptr().as_ptr()).as_mut_ptr() };
        match unsafe { pointer.cast::<Phase>().as_ptr().read() } {
            Phase::Open => unsafe {
                <Incoming<'d> as task::raw::Incoming<'d>>::receive::<
                    _,
                    _,
                    _,
                    Id<'d, ID>,
                    _,
                    body::Segmented,
                    Fields,
                    Phase,
                    (),
                    7,
                    false,
                    DATA,
                    1,
                >(
                    conn,
                    owner,
                    limits,
                    input,
                    Phase::Ready,
                    [Phase::Ready],
                    data,
                    boundary,
                    ledger,
                    mode,
                )
            },
            Phase::Ready => unsafe {
                <Incoming<'d> as task::raw::Incoming<'d>>::ready::<Product<Ready<'d>>, _, _, _, DATA>(
                    input, data, conn,
                )
            },
            Phase::Status | Phase::Head | Phase::Body => {
                <Incoming<'d> as task::raw::Incoming<'d>>::output::<_, _, _, 7, DATA, false>(
                    input, data, boundary, owner, mode,
                );
            }
        }
        schedule::ControlTurn::idle()
    }

    unsafe fn select<O: credit::Origin, F, M, P, const LANE: usize>(
        self: Pin<&mut Self>,
        mut input: credit::raw::Loan<
            slot::Occupied<'_, schedule::Entry<'_, stream::Key, Self::Incoming, 7>>,
            O,
        >,
        _: &mut credit::raw::Ledger<'_, O>,
        conn: &mut Connection<'d, F, Self::Evidence>,
        _: &mut (),
        _: &mut (),
        _: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, Id<'d, ID>, M, P>,
    ) -> schedule::ControlTurn<conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: timers::Transitions>,
        P: task::raw::Diagnostics<Id<'d, ID>, M, Self::Evidence, false>,
    {
        let owner = turn.owner;
        let mode = &mut *turn.mode;
        let report = &mut *turn.report;
        let pointer = unsafe { (*input.as_mut_ptr().as_ptr()).as_mut_ptr() };
        match unsafe { pointer.cast::<Phase>().as_ptr().read() } {
            Phase::Ready => unsafe {
                <Incoming<'d> as task::raw::Incoming<'d>>::respond::<
                    Phase,
                    (),
                    Request,
                    body::Segmented,
                    H,
                    H,
                    _,
                    _,
                    _,
                    Id<'d, ID>,
                    _,
                    _,
                    (),
                    7,
                    false,
                >(
                    input,
                    conn,
                    owner,
                    &self.as_ref().get_ref().handler,
                    (),
                    mode,
                    report,
                )
            },
            Phase::Open => {
                let mut metadata = ManuallyDrop::new(input.into_uninit());
                let row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                schedule::ControlTurn::idle().apply(row)
            }
            Phase::Status => {
                let mut metadata = ManuallyDrop::new(input.into_uninit());
                let mut row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                let code = unsafe {
                    (*row
                        .as_mut_ptr()
                        .cast::<response::raw::Status<Phase>>()
                        .as_ptr())
                    .code
                };
                unsafe {
                    response::raw::Status::<Phase>::respond::<Incoming<'d>, _, _, _, _, _, 7, false>(
                        row, code, conn, owner, mode, report,
                    )
                }
            }
            Phase::Head => {
                let mut metadata = ManuallyDrop::new(input.into_uninit());
                let row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                unsafe {
                    task::raw::Output::<Incoming<'d>, 7, true, true, true>::selected(row)
                        .write::<_, _, _, _, _, _, false>(
                            conn,
                            owner,
                            ControlFlow::<_, Infallible>::Break(life::Outcome::Completed),
                            mode,
                            report,
                        )
                }
            }
            Phase::Body => {
                let mut metadata = ManuallyDrop::new(input.into_uninit());
                let row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                unsafe {
                    task::raw::Output::<Incoming<'d>, 7, true, false, true>::selected(row)
                        .write::<_, _, _, _, _, _, false>(
                            conn,
                            owner,
                            ControlFlow::<_, Infallible>::Break(life::Outcome::Completed),
                            mode,
                            report,
                        )
                }
            }
        }
    }
}

impl<'d, ID, H, B> app::Spec<'d, ID> for Route<H, B>
where
    ID: Identity + 'd,
    H: manifold::Route<H, Request = Request, Kind = dispatch::Sync, Stream<'d> = dispatch::Never>,
    for<'value> H: manifold::Invoke<'d, H, &'value mut Option<BytesBody<'d>>, Infallible>,
    B: bound::Bound + 'd,
{
    type Failure = Infallible;
    type Fields = <Self as Decode<'d>>::Plan;
    type Evidence = event::Ignore;
    type Egress = B;
    type State = task::raw::Requests<Incoming<'d>, 7>;
    type Work = ();
    type Config = server::Config;
    type Build = alloc::Error;
    const TIMING: bool = false;
    const FAULT: bool = true;
    const ARM_AFTER_FLUSH: bool = true;

    fn layout(&self, limits: &Self::Config) -> app::Layout {
        app::Layout::new(
            config::DEFAULT_STREAM_CAPACITY,
            limits.max_connection_body_bytes,
        )
    }

    fn state(&self, capacity: app::Capacity, _: &Self::Config) -> Result<Self::State, Self::Build> {
        task::raw::Requests::try_new(capacity.streams())
    }

    fn expire<M, D>(
        self: Pin<&mut Self>,
        _: &mut Self::State,
        _: &mut Connection<'d, Self::Fields, Self::Evidence>,
        _: Id<'d, ID>,
        _: &mut Projection<'_, 'd, M, D>,
        _: &mut schedule::Egress,
    ) -> Deadline
    where
        M: life::Mode<Id<'d, ID>, stream::Key>,
        D: timers::Policy<'d>,
    {
        Deadline::Ready
    }

    fn drive<'work, M, P, const RETRY: bool>(
        mut self: Pin<&mut Self>,
        state: &mut Self::State,
        native: &mut Connection<'d, Self::Fields, Self::Evidence>,
        _: &mut Self::Work,
        limits: &Self::Config,
        work: Work<'work, 'd>,
        owner: Id<'d, ID>,
        wake: ready::Target<'d>,
        _: &mut driver::Local<'d>,
        _: &mut M,
        report: &mut P,
        egress: schedule::Egress,
    ) -> Result<drain::Progress, app::Error<Self::Failure>>
    where
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: timers::Transitions>,
        P: app::Diagnostic<Self::Failure, Id<'d, ID>>,
    {
        let _reserve = work.share::<2>();
        let mut mode = Disabled;
        let mut turn = task::raw::Turn {
            owner,
            work,
            wake,
            mode: &mut mode,
            report,
        };
        if matches!(egress, schedule::Egress::Released) {
            let (rows, _) = unsafe { state.parts_mut() };
            while let Some(wake) = native.poll_wake() {
                rows.wake(wake);
            }
            rows.wake_egress();
            if native.has_event() || native.is_blocked() {
                state.pump::<_, _, _, _, Self, true, false>(
                    native,
                    self.as_mut(),
                    &mut (),
                    &mut (),
                    limits,
                    &mut turn,
                );
            } else {
                state.pump::<_, _, _, _, Self, false, false>(
                    native,
                    self.as_mut(),
                    &mut (),
                    &mut (),
                    limits,
                    &mut turn,
                );
            }
        }
        let mut events = drain::Events::new(work);
        while let Some(event) = events.next(native) {
            match event {
                Event::Head { message, head } => {
                    let result = self.as_ref().get_ref().begin(
                        head,
                        state,
                        native,
                        message.key(),
                        message.boundary(),
                        owner,
                        work,
                        limits,
                        turn.report,
                    )?;
                    if let ControlFlow::Break(code) = result {
                        native.streams().cancel(message.key(), code);
                    }
                }
                Event::Data { message, data } => {
                    let (rows, account) = unsafe { state.parts_mut() };
                    if let Some(selected) = rows.entry(message.key()) {
                        let selected = task::raw::Requests::<Incoming<'d>, 7>::receive::<
                            _,
                            _,
                            _,
                            _,
                            Self,
                            1,
                            false,
                        >(
                            selected.into_inner(),
                            account,
                            native,
                            [data],
                            message.boundary(),
                            self.as_mut(),
                            &mut (),
                            &mut (),
                            limits,
                            &mut turn,
                        );
                        rows.account(selected);
                    } else {
                        drop(data);
                    }
                }
                Event::Trailers { message, head } => {
                    if matches!(message.boundary(), Boundary::End) {
                        let (rows, account) = unsafe { state.parts_mut() };
                        if let Some(selected) = rows.entry(message.key()) {
                            let selected = task::raw::Requests::<Incoming<'d>, 7>::receive::<
                                _,
                                _,
                                _,
                                _,
                                Self,
                                0,
                                false,
                            >(
                                selected.into_inner(),
                                account,
                                native,
                                [],
                                Boundary::End,
                                self.as_mut(),
                                &mut (),
                                &mut (),
                                limits,
                                &mut turn,
                            );
                            rows.account(selected);
                        }
                    }
                    drop(head);
                }
                Event::Reset { stream, .. } => {
                    let (rows, account) = unsafe { state.parts_mut() };
                    if let Some(selected) = rows.entry(stream) {
                        if let Err(error) =
                            unsafe { Self::close(selected.into_inner(), account, native) }
                        {
                            native.streams().cancel(stream, error.code());
                        }
                    }
                }
                Event::Control | Event::Established | Event::Retired(_) => {}
            }
        }
        let progress = events.finish();
        {
            let (rows, _) = unsafe { state.parts_mut() };
            while let Some(wake) = native.poll_wake() {
                rows.wake(wake);
            }
        }
        state.pump::<_, _, _, _, Self, true, false>(
            native,
            self.as_mut(),
            &mut (),
            &mut (),
            limits,
            &mut turn,
        );
        let blocked = native.is_blocked() && unsafe { state.parts_mut() }.0.has_runnable();
        if blocked {
            let (rows, _) = unsafe { state.parts_mut() };
            while let Some(wake) = native.poll_wake() {
                rows.wake(wake);
            }
            state.pump::<_, _, _, _, Self, false, false>(
                native,
                self.as_mut(),
                &mut (),
                &mut (),
                limits,
                &mut turn,
            );
        }
        if !native.has_event() {
            let (rows, _) = unsafe { state.parts_mut() };
            while let Some(wake) = native.poll_wake() {
                rows.wake(wake);
            }
            state.pump::<_, _, _, _, Self, false, false>(
                native,
                self.as_mut(),
                &mut (),
                &mut (),
                limits,
                &mut turn,
            );
        }
        if native.has_event() || unsafe { state.parts_mut() }.0.has_runnable() {
            wake.wake();
        }
        Ok(progress)
    }

    fn activity(state: &Self::State) -> schedule::Quiescence {
        if state.parts().0.is_empty() {
            schedule::Quiescence::Quiet
        } else {
            schedule::Quiescence::Busy
        }
    }

    fn deadline(&self, _: &Self::State) -> Option<clock::Deadline<'d>> {
        None
    }

    fn closing<M>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        native: &mut Connection<'d, Self::Fields, Self::Evidence>,
        _: Id<'d, ID>,
        _: &mut M,
    ) where
        M: life::Mode<Id<'d, ID>, stream::Key>,
    {
        let (rows, account) = unsafe { state.parts_mut() };
        if !rows.is_empty() {
            for at in 0..rows.capacity() {
                let Some(key) = rows.key_at(at) else { continue };
                if let Some(entry) = rows.entry(key) {
                    if let Err(error) = unsafe { Self::close(entry.into_inner(), account, native) }
                    {
                        native.streams().cancel(key, error.code());
                    }
                }
            }
        }
        rows.clear();
    }
}

/// Borrowed HTTP/2 fields and body from their original owners.
pub struct Request<H = Head<packed::Decoded>, B = ()> {
    head: H,
    pub body: B,
}

impl<'req, O: Source + 'req, B> Request<&'req Head<packed::Decoded<O>>, B> {
    pub fn header(&self, name: &[u8]) -> Option<&'req [u8]> {
        self.head.owner().get(name)
    }

    pub fn path(&self) -> Option<&'req [u8]> {
        match self.head.form() {
            Form::Authority => None,
            _ => Some(self.head.borrow().path()),
        }
    }

    pub fn authority(&self) -> Option<&'req [u8]> {
        self.head.borrow().authority()
    }
}

impl request::Fields for Request {
    type Header = request::Discard;
    type RawHeaders = ();
    type Error = Infallible;

    fn prefix(_: &[u8]) -> request::Prefix<Self::Header> {
        request::Prefix::Miss(0)
    }
    fn slice(_: &[u8]) -> Option<Self::Header> {
        None
    }
    fn span(_: record::Span<'_>) -> Option<Self::Header> {
        None
    }
    fn set(_: &mut (), slot: Self::Header, _: &[u8], _: span::Span) -> Result<(), Infallible> {
        match slot {}
    }
}

impl route::Schema for Request {
    type Query = query::Discard;
    type RawParams = ();
    type Body = body::Segmented;
    type Head = packed::Decoded;
    type Frame = proof::Maybe;
    type View<'req, 'd, O: Source + 'req, B>
        = Request<&'req Head<packed::Decoded<O>>, B>
    where
        'd: 'req;
}

impl<'d, B, Ranges: Copy + 'd> route::Project<'d, B, Ranges> for Request {
    type Error<'body> = Infallible;

    fn reject<'body>(error: Infallible) -> route::Reject {
        match error {}
    }

    fn try_view<'req, 'body: 'req, O: Source + 'req>(
        head: &'req Head<packed::Decoded<O>>,
        body: B,
    ) -> Result<Self::View<'req, 'd, O, B>, Infallible>
    where
        'd: 'body,
        B: 'body,
    {
        Ok(Request { head, body })
    }
}
