use crate::{
    conn::{config, event},
    server::{
        self, app, response,
        runtime::input,
        service::{self, BytesBody, Connection, Request},
        state::Projection,
        task::{self, response::Deadline, timers, works},
    },
    stream,
};
use dope::{
    core::driver::{self, route::Identity, schedule::clock},
    manifold::network::{listener::conn::Id, wire},
};
use o3::{alloc, buffer::resident::bound};
use sark_core::{
    body,
    decode::{self, Decode},
    life::{self, mode::Disabled},
    manifold::{self, schedule, server::drain, stream::Boundary},
    request::{BindError, Head},
};
use sark_http::{
    field::metadata::{
        packed,
        section::{rules, state},
    },
    payload::response::dispatch,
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
        let length = head
            .control()
            .try_length()
            .map_err(decode::HeadError::ContentLength)?;
        let head = head
            .try_into()
            .map_err(BindError::Layout)
            .and_then(Head::try_bound)
            .map_err(decode::HeadError::Bind)?;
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
        self: Pin<&mut Self>,
        state: &mut Self::State,
        (native, mut source): app::raw::Ingress<'_, 's, 'w, 'd, Self::Fields, Self::Evidence, W>,
        _: &mut Self::Work,
        turn: task::raw::Turn<'_, 'work, 'd, Id<'d, ID>, M, P, Self::Config>,
        _: &mut driver::Local<'d>,
        egress: schedule::Egress,
    ) -> Result<drain::Progress, app::Error<Self::Failure>>
    where
        'd: 'w,
        W: wire::Spec + 'w,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: timers::Transitions>,
        P: app::Diagnostic<Self::Failure, Id<'d, ID>>,
    {
        let mut mode = Disabled;
        let mut turn = task::raw::Turn {
            owner: turn.owner,
            limits: turn.limits,
            work: turn.work,
            wake: turn.wake,
            mode: &mut mode,
            report: turn.report,
        };
        let mut router = works::Router {
            core: self,
            registry: &mut (),
            index: &mut (),
        };
        if matches!(egress, schedule::Egress::Released) {
            state.flow_wakes(native);
            state.requests.wake_egress();
            if native.has_event() || native.is_blocked() {
                router.pump::<_, _, _, _, 7, true, false>(state, native, &mut turn);
            } else {
                router.pump::<_, _, _, _, 7, false, false>(state, native, &mut turn);
            }
        }
        let mut total = drain::Progress::default();
        loop {
            let mut events = drain::Events::new(turn.work);
            let mut parsed = Ok(Poll::Ready(()));
            while let Some(mut ready) =
                unsafe { input::raw::Source::next(source.as_deref_mut(), native, &mut parsed) }
            {
                let Some(permit) = events.permit() else {
                    break;
                };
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
                        let route = router.core.as_ref().get_ref();
                        let (head, length) = match route.try_head(head) {
                            Ok(head) => head,
                            Err(error) => {
                                if let Err(code) = unsafe {
                                    response::raw::Status::<service::raw::Phase>::queue::<
                                        _,
                                        (),
                                        _,
                                        _,
                                        _,
                                        7,
                                        false,
                                    >(
                                        &mut state.requests,
                                        native,
                                        key,
                                        turn.limits.max_outbound_bytes,
                                        error.status(),
                                        turn.mode,
                                    )
                                } {
                                    let code = match state.requests.entry(key) {
                                        Some(entry) => match unsafe {
                                            service::raw::close(
                                                entry.into_inner(),
                                                &mut state.body_credit,
                                                native,
                                            )
                                        } {
                                            Ok(()) => code,
                                            Err(error) => error.code(),
                                        },
                                        None => code,
                                    };
                                    native.streams().cancel(key, code);
                                }
                                continue;
                            }
                        };
                        let direct = (matches!(boundary, Boundary::End)
                            && !state.requests.has_runnable())
                        .then_some(permit);
                        let mut opening =
                            works::events::Opening::new(state, native, &mut turn, key, boundary);
                        let start = match opening.body::<body::Segmented, false>(length, usize::MAX)
                        {
                            Ok(start) => start,
                            Err(code) => {
                                drop(head);
                                native.streams().cancel(key, code);
                                continue;
                            }
                        };
                        let result = unsafe {
                            <Self as task::raw::Select<'d, ID, 7, false>>::start::<
                                service::raw::Phase,
                                (),
                                Request,
                                body::Segmented,
                                H,
                                H,
                                _,
                                _,
                                _,
                                (),
                            >(
                                &mut opening,
                                head.into(),
                                start,
                                [service::raw::Phase::Open, service::raw::Phase::Ready],
                                direct,
                                &route.handler,
                                (),
                            )
                        }?;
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
                        if let Some(selected) = state.requests.entry(key) {
                            let selected = router.receive::<_, _, _, _, 7, 1, false>(
                                selected.into_inner(),
                                &mut state.body_credit,
                                native,
                                [data],
                                boundary,
                                &mut turn,
                            );
                            state.requests.account(selected);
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
                        if matches!(boundary, Boundary::End)
                            && let Some(selected) = state.requests.entry(key)
                        {
                            let selected = router.receive::<_, _, _, _, 7, 0, false>(
                                selected.into_inner(),
                                &mut state.body_credit,
                                native,
                                [],
                                Boundary::End,
                                &mut turn,
                            );
                            state.requests.account(selected);
                        }
                        drop(head);
                    }
                    event::Event::StreamReset { stream_id: sid, .. } => {
                        let key = *sid;
                        let native = ready.discard();
                        if let Some(selected) = state.requests.entry(key)
                            && let Err(error) = unsafe {
                                service::raw::close(
                                    selected.into_inner(),
                                    &mut state.body_credit,
                                    native,
                                )
                            }
                        {
                            native.streams().cancel(key, error.code());
                        }
                    }
                    event::Event::GoAway { .. }
                    | event::Event::PushPromise { .. }
                    | event::Event::PrefaceComplete
                    | event::Event::SettingsApplied
                    | event::Event::SettingsAck
                    | event::Event::Ping { .. } => {
                        ready.discard();
                    }
                    event::Event::EgressRetired { write } => match *write {},
                }
            }
            let parsed = match parsed {
                Err(cause) if !cause.is_pressure() => return Err(cause.into()),
                other => other,
            };
            let mut progress = events.finish();
            state.flow_wakes(native);
            if router
                .pump::<_, _, _, _, 7, false, false>(state, native, &mut turn)
                .turns
                != 0
            {
                progress.record();
            }
            if native.has_event() || state.requests.has_runnable() {
                turn.wake.wake();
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
        if state.requests.is_empty() {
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
        if !state.requests.is_empty() {
            for at in 0..state.requests.capacity() {
                let Some(entry) = state.requests.entry_at_mut(at) else {
                    continue;
                };
                let key = entry.key();
                if let Err(error) = unsafe {
                    service::raw::close(entry.into_inner(), &mut state.body_credit, native)
                } {
                    native.streams().cancel(key, error.code());
                }
            }
        }
        state.requests.clear();
    }
}
