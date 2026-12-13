use crate::{
    conn::{self, config, event},
    frame::numbers,
    server::{
        self, RoutedInput, app, lane,
        response::Head,
        runtime::input,
        service::{BytesBody, Connection, Fields, Incoming, Request},
        task::{
            response::{Deadline, Output},
            run,
            works::{self, events},
        },
    },
};
use dope::{
    core::driver::{self, route::Identity, schedule::clock},
    manifold::network::{listener::conn::Id, wire},
};
use o3::{
    alloc,
    buffer::resident::bound,
    depot::map::{self, keyed::exact::phase},
};
use sark_core::{
    body::{self, credit},
    decode::{Decode, HeadError},
    http::{
        field::metadata::{
            packed,
            section::{rules, state::decode},
        },
        payload::response::dispatch,
    },
    life::{self, mode::Disabled, session::report::Close},
    manifold::{
        self,
        deadline::control,
        schedule::{self, LANES},
        server::drain,
        stream::Boundary,
    },
    request::{BindError, binding},
};
use std::{convert::Infallible, marker::PhantomData, ops::ControlFlow, pin::Pin, task::Poll};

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
    type Head = (binding::Head<packed::Decoded>, Option<usize>);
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
            .and_then(binding::Head::try_bound)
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
    type State = run::Requests<'d, Self, LANES>;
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
        run::Requests::try_new(capacity.streams())
    }

    fn expire<M, S>(
        self: Pin<&mut Self>,
        _: &mut Self::State,
        _: &mut Connection<'d, Self::Fields, Self::Evidence>,
        _: Id<'d, ID>,
        mode: &mut control::Project<'_, 'd, M, S, crate::Key>,
        _: &mut schedule::Egress,
    ) -> Deadline
    where
        M: life::Mode<Id<'d, ID>, crate::Key>,
        S: control::State<'d, crate::Key, Due: Into<Infallible>>,
    {
        Deadline::unpolled(mode)
    }

    fn drive<'s, 'w, 'work, W, X>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        mut input: input::Ingress<'_, 's, 'w, 'd, ID, Self, W>,
        _: &mut Self::Work,
        turn: run::Turn<'_, 'work, 'd, X, Self::Config>,
        _: &mut driver::Local<'d>,
        egress: schedule::Egress,
    ) -> Result<drain::Progress, app::Error<Self::Failure>>
    where
        'd: 'w,
        W: wire::Spec + 'w,
        X: lane::Plan<'d, Conn = Id<'d, ID>, Fields = Self::Fields, Evidence = event::Ignore>,
    {
        let native = input.native();
        let mut mode = Disabled(());
        let mut turn =
            run::Turn::<lane::Bundle<'d, ID, Disabled, X::Report, X::Fields, event::Ignore>> {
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
            state.wake_egress();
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
            while let Some(ready) = input.next_event(&mut parsed) {
                let direct = super::Direct {
                    router: &mut router,
                    state,
                    turn: &mut turn,
                };
                if <_ as events::Dispatch<'d, _>>::receive(direct, ready, &mut events)?.is_break() {
                    state.flow_wakes(input.native());
                    total.merge(events.finish());
                    return Ok(total);
                }
            }
            let parsed = match parsed {
                Err(cause) if !cause.is_pressure() => return Err(cause.into()),
                other => other,
            };
            let native = input.native();
            let mut progress = events.finish();
            state.flow_wakes(native);
            if router
                .pump::<_, _, LANES, false, false>(state, native, &mut turn)
                .turns
                != 0
            {
                progress.record();
            }
            if native.has_event() || state.has_runnable() {
                turn.wake.wake();
            }
            total.merge(progress);
            match parsed {
                Err(_) if progress.has_drained() => {}
                Err(cause) => return Err(cause.into()),
                Ok(_) => return Ok(total),
            }
        }
    }

    fn activity(state: &Self::State, egress: schedule::Egress) -> schedule::Quiescence {
        state.rows.inspect(|rows| rows.progress(egress))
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
        close: Option<&mut Close>,
    ) where
        M: life::Mode<Id<'d, ID>, crate::Key>,
    {
        state.enter(|book| {
            let count = book.requests.len();
            let mut indices = 0..book.requests.capacity();
            while !book.requests.is_empty()
                && let Some(entry) = schedule::Records::scan(book.requests, &mut indices)
            {
                Incoming::close(entry, &mut book.body_credit, native, None);
            }
            book.requests.clear();
            book.settled(count, close);
        });
    }
}

impl<'d, H, B> run::Family<'d> for Route<H, B> {
    type Incoming<O: credit::Origin> = Incoming<'d, O>;
}

impl<'d, ID, H, B> run::Select<'d, ID, LANES, false> for Route<H, B>
where
    ID: Identity + 'd,
    H: manifold::Route<H, Request = Request, Kind = dispatch::Sync, Stream<'d> = dispatch::Never>,
    for<'value> H: manifold::Invoke<'d, H, &'value mut Option<BytesBody<'d>>, Infallible>,
    B: bound::Bound + 'd,
{
    type Evidence = event::Ignore;
    type Registry = ();
    type Index = ();

    fn index(_: map::Plan) -> Result<Self::Index, alloc::Error> {
        Ok(())
    }

    fn data<O: credit::Origin, X, const DATA: usize>(
        _: &mut works::Router<'_, Self, (), ()>,
        current: RoutedInput<'_, '_, '_, '_, '_, 'd, Self::Incoming<O>, O, X, LANES>,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
    ) -> schedule::ControlTurn<conn::DataBlock>
    where
        [(); DATA]: event::AtMostOne,
        X: lane::Plan<'d, Conn = Id<'d, ID>, Evidence = Self::Evidence>,
        X::Report: run::Diagnostics<Id<'d, ID>, X::Mode, Self::Evidence, false>,
    {
        match current.row.get() {
            Incoming::Open(_) => <Incoming<'d, O> as run::Incoming<'d>>::receive::<
                O,
                X,
                body::Segmented,
                Fields,
                LANES,
                false,
                DATA,
                true,
            >(
                current,
                |row| match row {
                    Incoming::Open(value) => value,
                    _ => unreachable!("open"),
                },
                |row| match row {
                    Incoming::Open(value) => value,
                    _ => unreachable!("open"),
                },
                Incoming::Ready,
                data,
                boundary,
            ),
            Incoming::Ready(_) => {
                for data in data {
                    data.discard();
                }
                if DATA != 0 {
                    let key = current.row.key();
                    current.row.retire();
                    current
                        .native
                        .egress()
                        .cancel(key, numbers::ErrorCode::ProtocolError);
                }
            }
            Incoming::Status { .. } | Incoming::Head { .. } | Incoming::Body(_) => {
                <Incoming<'d, O> as run::Incoming<'d>>::output::<_, _, LANES, DATA, false>(
                    current.row,
                    data,
                    boundary,
                    current.turn.owner,
                    current.turn.mode,
                );
            }
        }
        schedule::ControlTurn::idle()
    }

    fn select<O: credit::Origin, X, const LANE: usize>(
        router: &mut works::Router<'_, Self, (), ()>,
        current: RoutedInput<'_, '_, '_, '_, '_, 'd, Self::Incoming<O>, O, X, LANES>,
    ) -> schedule::ControlTurn<conn::DataBlock>
    where
        X: lane::Plan<'d, Conn = Id<'d, ID>, Evidence = Self::Evidence>,
        X::Report: run::Diagnostics<Id<'d, ID>, X::Mode, Self::Evidence, false>,
    {
        let run::Input {
            row,
            native: conn,
            turn,
            ..
        } = current;
        match row.get() {
            Incoming::Ready(_) => {
                if !conn.protocol().is_idle() {
                    return schedule::ControlTurn::blocked(conn::DataBlock::Egress).apply(row);
                }
                let (Incoming::Ready(product), vacant) = row.take() else {
                    unreachable!("ready")
                };
                <Self as run::Select<'d, ID, LANES, false>>::respond::<H, H, O, X, (), { u8::MAX }>(
                    vacant,
                    product,
                    conn,
                    &router.core.as_ref().get_ref().handler,
                    (),
                    turn,
                )
            }
            Incoming::Open(_) => schedule::ControlTurn::idle().apply(row),
            Incoming::Status { code } => {
                let code = *code;
                Head::reject::<_, Self::Evidence, _, _, _, LANES, false>(
                    row,
                    code,
                    (turn.clock, turn.now.into()),
                    conn.egress(),
                    turn.owner,
                    turn.mode,
                    turn.report,
                )
            }
            Incoming::Head { .. } => Output::<_, LANES, phase::Occupied, true, true>::selected(row)
                .write::<Self::Evidence, _, _, _, _, false>(
                    conn.egress(),
                    turn.owner,
                    ControlFlow::<_, Infallible>::Break(life::Outcome::Completed),
                    turn.mode,
                    turn.report,
                ),
            Incoming::Body(_) => Output::<_, LANES, phase::Occupied, false, true>::selected(row)
                .write::<Self::Evidence, _, _, _, _, false>(
                conn.egress(),
                turn.owner,
                ControlFlow::<_, Infallible>::Break(life::Outcome::Completed),
                turn.mode,
                turn.report,
            ),
        }
    }
}
