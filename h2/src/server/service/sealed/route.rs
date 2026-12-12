use crate::{
    conn::{config, event},
    server::{
        self, app, lane, response,
        runtime::input,
        service::{self, BytesBody, Connection, Request},
        task::{self, response::Deadline, works},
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
    deadline::control,
    decode::{Decode, HeadError},
    life::{self, mode::Disabled},
    manifold::{
        self,
        schedule::{self, LANES},
        server::drain,
        stream::Boundary,
    },
    request::{self, BindError},
};
use sark_http::{
    field::metadata::{
        packed,
        section::{rules, state::decode},
    },
    payload::response::dispatch,
};
use std::{convert::Infallible, marker::PhantomData, ops::ControlFlow, pin::Pin, ptr, task::Poll};

/// A manual handler represented as the canonical protocol-neutral decoder.
pub struct Route<H, B> {
    pub(in crate::server::service) handler: H,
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

impl<'d, H, B> Decode<'d> for Route<H, B>
where
    H: manifold::Route<H, Request = Request, Kind = dispatch::Sync, Stream<'d> = dispatch::Never>,
    B: bound::Bound + 'd,
{
    type Head = (request::raw::Head<packed::Decoded>, Option<usize>);
    type Plan = rules::RetainRaw;
    type Cause = Infallible;
    type Egress = B;

    fn try_head(&self, head: decode::Head<Self::Plan>) -> Result<Self::Head, HeadError> {
        let length = head
            .control()
            .try_length()
            .map_err(HeadError::ContentLength)?;
        let head = head
            .try_into()
            .map_err(BindError::Layout)
            .and_then(request::raw::Head::try_bound)
            .map_err(HeadError::Bind)?;
        Ok((head, length))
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
    type State = task::raw::Requests<service::raw::Incoming<'d>, LANES>;
    type Work = ();
    type Config = server::Config;
    type Due = Infallible;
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

    fn expire<M, S>(
        self: Pin<&mut Self>,
        _: &mut Self::State,
        _: &mut Connection<'d, Self::Fields, Self::Evidence>,
        _: Id<'d, ID>,
        mode: &mut control::Project<'_, 'd, M, S, stream::Key>,
        _: &mut schedule::Egress,
    ) -> Deadline
    where
        M: life::Mode<Id<'d, ID>, stream::Key>,
        S: control::State<'d, stream::Key, Due: Into<Infallible>>,
    {
        Deadline::unpolled(mode)
    }

    fn drive<'s, 'w, 'work, W, X>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        input: input::raw::Ingress<'_, 's, 'w, 'd, Self::Fields, Self::Evidence, W, ID::Path>,
        _: &mut Self::Work,
        turn: task::raw::Turn<'_, 'work, 'd, X, Self::Config>,
        _: &mut driver::Local<'d>,
        egress: schedule::Egress,
    ) -> Result<drain::Progress, app::Error<Self::Failure>>
    where
        'd: 'w,
        W: wire::Spec + 'w,
        X: lane::Plan<'d, Conn = Id<'d, ID>, Fields = Self::Fields, Evidence = event::Ignore>,
    {
        let (native, mut source) = input.into_parts();
        let mut mode = Disabled(());
        let mut turn = task::raw::Turn::<
            lane::Bundle<'d, ID, Disabled, X::Report, X::Fields, event::Ignore>,
        > {
            owner: turn.owner,
            limits: turn.limits,
            work: turn.work,
            now: turn.now,
            clock: turn.clock,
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
                router.pump::<_, _, LANES, true, false>(state, native, &mut turn);
            } else {
                router.pump::<_, _, LANES, false, false>(state, native, &mut turn);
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
                                        LANES,
                                        false,
                                    >(
                                        &mut state.requests,
                                        native.egress(),
                                        key,
                                        turn.limits.max_outbound_bytes,
                                        error.status(),
                                        turn.mode,
                                    )
                                } {
                                    if let Some(entry) = state.requests.entry(key) {
                                        unsafe {
                                            service::raw::close(
                                                entry.into_inner(),
                                                &mut state.body_credit,
                                                native,
                                                Some(code),
                                            )
                                        };
                                    } else {
                                        native.egress().cancel(key, code);
                                    }
                                }
                                continue;
                            }
                        };
                        let direct = (matches!(boundary, Boundary::End)
                            && !state.requests.has_runnable())
                        .then_some(permit);
                        let mut opening =
                            task::raw::Opening::new(state, native, &mut turn, key, boundary);
                        let start = match opening.body::<body::Segmented, false>(length, usize::MAX)
                        {
                            Ok(start) => start,
                            Err(code) => {
                                drop(head);
                                native.egress().cancel(key, code);
                                continue;
                            }
                        };
                        let result = unsafe {
                            <Self as task::raw::Select<'d, ID, LANES, false>>::start::<
                                H,
                                H,
                                _,
                                (),
                                { u8::MAX },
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
                            native.egress().cancel(key, code);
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
                        router.receive(state, key, native, [data], boundary, &mut turn);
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
                            router.receive(state, key, native, [], boundary, &mut turn);
                        }
                        drop(head);
                    }
                    event::Event::StreamReset { stream_id: sid, .. } => {
                        let key = *sid;
                        let native = ready.discard();
                        if let Some(row) = state.requests.entry(key) {
                            unsafe {
                                service::raw::close(
                                    row.into_inner(),
                                    &mut state.body_credit,
                                    native,
                                    None,
                                )
                            };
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
                .pump::<_, _, LANES, false, false>(state, native, &mut turn)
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
                Err(_) if progress.has_drained() && !progress.is_exhausted() => {}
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
                unsafe {
                    service::raw::close(entry.into_inner(), &mut state.body_credit, native, None)
                };
            }
        }
        state.requests.clear();
    }
}
