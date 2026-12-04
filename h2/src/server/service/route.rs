use crate::{
    conn::{config, event},
    server::{
        self, app,
        runtime::input,
        service::{self, BytesBody, Connection, Request, select},
        state::Projection,
        task::{self, response::Deadline, timers, works},
    },
    stream,
};
use dope::{
    core::driver::{
        self,
        route::Identity,
        schedule::{app::Work, clock, ready},
    },
    manifold::network::{listener::conn::Id, wire},
};
use o3::{alloc, buffer::resident::bound};
use sark_core::{
    decode::{self, Decode},
    life::{self, mode::Disabled},
    manifold::{self, schedule, server::drain, stream::Boundary},
    request::{BindError, Head},
};
use sark_http::{
    field::{
        metadata::{
            packed,
            section::{rules, state},
        },
        text::IntError,
    },
    payload::response::dispatch,
    request,
};
use std::{convert::Infallible, marker::PhantomData, ops::ControlFlow, pin::Pin, ptr, task::Poll};

/// A manual handler represented as the canonical protocol-neutral decoder.
pub struct Route<H, B> {
    pub(super) handler: H,
    bound: PhantomData<fn() -> B>,
}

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

impl<'d, ID, H, B> app::raw::Spec<'d, ID> for Route<H, B>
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
    type State = task::raw::Requests<service::raw::Incoming<'d>, 7>;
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

    unsafe fn drive<'s, 'w, 'work, W, M, P>(
        mut self: Pin<&mut Self>,
        state: &mut Self::State,
        native: &mut Connection<'d, Self::Fields, Self::Evidence>,
        mut source: Option<&mut input::raw::Source<'s, 'w, 'd, W>>,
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
        'd: 'w,
        W: wire::Spec + 'w,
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
                works::pump::<_, _, _, _, Self, 7, true, false>(
                    state,
                    native,
                    self.as_mut(),
                    &mut (),
                    &mut (),
                    limits,
                    &mut turn,
                );
            } else {
                works::pump::<_, _, _, _, Self, 7, false, false>(
                    state,
                    native,
                    self.as_mut(),
                    &mut (),
                    &mut (),
                    limits,
                    &mut turn,
                );
            }
        }
        let mut total = drain::Progress::default();
        loop {
            let mut events = drain::Events::new(work);
            let mut parsed = Ok(Poll::Ready(()));
            while let Some(mut ready) =
                unsafe { input::raw::Source::next(source.as_deref_mut(), native, &mut parsed) }
            {
                if events.permit().is_none() {
                    break;
                }
                match unsafe { ready.get_mut() } {
                    event::Event::Head {
                        stream_id: sid,
                        head,
                        boundary,
                    } => {
                        let (key, boundary, head) = (*sid, *boundary, unsafe { ptr::read(head) });
                        let native = unsafe {
                            ready.finish::<false>(matches!(boundary, Boundary::End).then_some(key))
                        };
                        let result = select::begin(
                            self.as_ref().get_ref(),
                            head,
                            state,
                            native,
                            key,
                            boundary,
                            owner,
                            work,
                            limits,
                            turn.report,
                        )?;
                        if let ControlFlow::Break(code) = result {
                            native.streams().cancel(key, code);
                        }
                    }
                    event::Event::Data {
                        stream_id: sid,
                        data,
                        boundary,
                    } => {
                        let (key, boundary, data) = (*sid, *boundary, unsafe { ptr::read(data) });
                        let native = unsafe {
                            ready.finish::<false>(matches!(boundary, Boundary::End).then_some(key))
                        };
                        let (rows, account) = unsafe { state.parts_mut() };
                        if let Some(selected) = rows.entry(key) {
                            let selected =
                                works::receive::<
                                    _,
                                    _,
                                    _,
                                    _,
                                    Self,
                                    7,
                                    1,
                                    false,
                                >(
                                    selected.into_inner(),
                                    account,
                                    native,
                                    [data],
                                    boundary,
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
                    event::Event::Trailers {
                        stream_id: sid,
                        head,
                        boundary,
                    } => {
                        let (key, boundary, head) = (*sid, *boundary, unsafe { ptr::read(head) });
                        let native = unsafe {
                            ready.finish::<false>(matches!(boundary, Boundary::End).then_some(key))
                        };
                        if matches!(boundary, Boundary::End) {
                            let (rows, account) = unsafe { state.parts_mut() };
                            if let Some(selected) = rows.entry(key) {
                                let selected =
                                    works::receive::<
                                        _,
                                        _,
                                        _,
                                        _,
                                        Self,
                                        7,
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
                    event::Event::StreamReset { stream_id: sid, .. } => {
                        let key = *sid;
                        let native = unsafe { ready.finish::<true>(Some(key)) };
                        let (rows, account) = unsafe { state.parts_mut() };
                        if let Some(selected) = rows.entry(key) {
                            if let Err(error) = unsafe {
                                service::raw::close(selected.into_inner(), account, native)
                            } {
                                native.streams().cancel(key, error.code());
                            }
                        }
                    }
                    event::Event::GoAway { debug, .. } => unsafe {
                        ptr::drop_in_place(debug);
                        ready.finish::<false>(None);
                    },
                    event::Event::PushPromise { head, .. } => unsafe {
                        ptr::drop_in_place(head);
                        ready.finish::<false>(None);
                    },
                    event::Event::PrefaceComplete
                    | event::Event::SettingsApplied
                    | event::Event::SettingsAck
                    | event::Event::Ping { .. } => {
                        unsafe { ready.finish::<false>(None) };
                    }
                    event::Event::EgressRetired { write } => match *write {},
                }
            }
            let parsed = match parsed {
                Err(cause) if !cause.is_pressure() => return Err(cause.into()),
                other => other,
            };
            let mut progress = events.finish();
            {
                let (rows, _) = unsafe { state.parts_mut() };
                while let Some(wake) = native.poll_wake() {
                    rows.wake(wake);
                }
            }
            if works::pump::<_, _, _, _, Self, 7, false, false>(
                    state,
                    native,
                    self.as_mut(),
                    &mut (),
                    &mut (),
                    limits,
                    &mut turn,
                )
                .turns
                != 0
            {
                progress.record();
            }
            if native.has_event() || unsafe { state.parts_mut() }.0.has_runnable() {
                wake.wake();
            }
            total.merge(progress);
            match parsed {
                Err(cause)
                    if cause.is_pressure()
                        && progress.has_drained()
                        && !progress.is_exhausted() => {}
                Err(cause) => return Err(cause.into()),
                Ok(_) => return Ok(total),
            }
        }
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
                    if let Err(error) =
                        unsafe { service::raw::close(entry.into_inner(), account, native) }
                    {
                        native.streams().cancel(key, error.code());
                    }
                }
            }
        }
        rows.clear();
    }
}
