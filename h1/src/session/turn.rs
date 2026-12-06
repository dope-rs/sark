use crate::{
    Cursor, pump,
    server::{
        date,
        deadline::{Body, Head, Progress},
    },
    session::{self, Conn, Flow, MINIMUM, Request, output},
    switch::{self, Engine as _},
    wire::{Failure, head::Connection, recv},
};
use dope::{
    core::driver::{self, route::Identity},
    manifold::network::{
        conn::egress::{self, Pending, exec, reserve},
        listener::conn::{
            self,
            write::{self, HEADER_CAPACITY, error},
        },
        wire::{self, receive::discard},
    },
};
use sark_core::{life::sequence, manifold::Content};
use std::{mem::MaybeUninit, ops::ControlFlow, pin::Pin};

pub struct Worker<'a, D, L> {
    pub app: Pin<&'a mut D>,
    pub life: &'a mut L,
    pub clock: &'a date::Clock,
}

pub(super) fn run<'w, 'd: 'w, ID, W, L, D>(
    session: &mut Conn<'d, D::Request, D::Activity, L::Session, D::Switch>,
    worker: &mut Worker<'_, D, L>,
    id: conn::Id<'d, ID>,
    ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
    mut fresh: &[u8],
    driver: &mut driver::Local<'d>,
    tail: &mut pump::Tail<<D::Switch as switch::Engine<'d>>::Staged>,
) -> (Flow, Progress)
where
    ID: Identity,
    W: wire::Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: session::Dispatch<'d, ID, W, L>,
    for<'mode> reserve::Capacity<HEADER_CAPACITY>:
        TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
{
    let app = &mut worker.app;
    let life = &mut *worker.life;
    let clock = worker.clock;
    *tail = pump::Tail::Empty;
    'ready: {
        let error = 'buffer: {
            let op = match session.transitions.mode() {
                switch::Mode::Switching(kind) => pump::Operation::Switch(kind),
                switch::Mode::Raw(kind) => break 'buffer pump::Reject::Raw(kind),
                switch::Mode::Http if output::Activity::is_active(&session.response.active) => {
                    pump::Operation::Task
                }
                switch::Mode::Http => {
                    if session.response.connection == Connection::Close
                        || session.response.reason.is_some()
                    {
                        session.receive.discard -= fresh.len().min(session.receive.discard);
                        return (Flow::Continue, Progress::default());
                    }
                    if session.receive.discard != 0 {
                        let take = fresh.len().min(session.receive.discard);
                        let (_, rest) = fresh.split_at(take);
                        if let Err(error) =
                            recv::append(&mut session.recv, pump::Operation::Append, rest)
                        {
                            break 'buffer error;
                        }
                        session.receive.discard -= take;
                        if rest.is_empty() {
                            let head = if session.receive.discard == 0 {
                                Head::Ready
                            } else {
                                Head::Unchanged
                            };
                            return (Flow::Continue, Progress::new(head, Body::None));
                        }
                        fresh = &[];
                    }
                    break 'ready;
                }
            };
            match recv::append(&mut session.recv, op, fresh) {
                Ok(()) => return (Flow::Continue, Progress::default()),
                Err(error) => error,
            }
        };
        life.diagnostic(&Failure::Pump(error));
        ctx.close_after();
        return (Flow::Closed, Progress::default());
    }
    let cause = 'admit: {
        let mut backing = MaybeUninit::uninit();
        let mut native = match write::raw::Output::try_new(ctx, driver, &mut backing) {
            Ok(native) => native,
            Err(cause) => break 'admit cause,
        };
        let mut input = if session.recv.is_empty() {
            Cursor::Borrowed((&mut session.recv, fresh))
        } else {
            if let Err(error) = recv::append(&mut session.recv, pump::Operation::Prepare, fresh) {
                drop(native);
                ctx.close_after();
                life.diagnostic(&Failure::Pump(error));
                return (Flow::Closed, Progress::default());
            }
            Cursor::Buffered(&mut session.recv)
        };
        let mut turn = session::raw::Turn {
            clock,
            id,
            receive: &mut session.receive,
            writer: session::Writer {
                capture: L::Response::default(),
                connection: session.response.connection,
                output: &mut session.response,
                checkpoint: 0,
            },
            transitions: &mut session.transitions,
            tail,
            origin: fresh.len(),
            remaining: 32,
            progress: Progress::default(),
        };
        let result = 'dispatch: {
            while turn.remaining != 0 {
                let written = native.written();
                if written.get() > (HEADER_CAPACITY - MINIMUM) as u32
                    || matches!(turn.writer.connection, Connection::Close)
                    || (input.as_ref().is_empty() && !session.state.has_work())
                {
                    break;
                }
                turn.remaining -= 1;
                turn.progress.head = Head::Ready;
                turn.writer.checkpoint = written.into_usize();
                match app
                    .as_mut()
                    .dispatch(&mut input, &mut session.state, &mut turn, life, native)
                {
                    ControlFlow::Continue(next) => native = next,
                    ControlFlow::Break(result) => break 'dispatch result,
                }
            }
            unsafe { turn.idle(&session.state, &mut input, native, life) }
        };
        let session::raw::Turn {
            receive,
            writer: session::Writer {
                capture: _capture, ..
            },
            tail,
            mut progress,
            ..
        } = turn;
        if receive.discard != 0 || session.state.has_input() {
            progress.head = Head::Body;
        }
        let flow = match result {
            Ok(Ok(Flow::Closed)) => return (Flow::Closed, Progress::default()),
            Ok(Ok(flow)) => flow,
            Ok(Err(cause)) => {
                ctx.reject(conn::Failure::Write(cause));
                *tail = pump::Tail::Empty;
                return (Flow::Closed, Progress::default());
            }
            Err(error) => {
                ctx.close_after();
                life.diagnostic(&Failure::Pump(error));
                return (Flow::Closed, Progress::default());
            }
        };
        if let Some(prefix) = discard::Prefix::try_new(receive.discard)
            && matches!(ctx.try_discard(prefix), discard::Start::Started)
        {
            receive.discard = 0;
        }
        return (flow, progress);
    };
    match cause {
        error::Admission::Deferred(_) => {
            let body = session.state.has_input();
            let progress = match (fresh.is_empty(), body) {
                (false, true) => Progress::new(Head::Body, Body::Progress),
                (false, false) => Progress::new(Head::Pending, Body::None),
                (true, false) if !session.recv.is_empty() => {
                    Progress::new(Head::Pending, Body::None)
                }
                (true, _) => Progress::default(),
            };
            match recv::append(&mut session.recv, pump::Operation::Append, fresh) {
                Ok(()) => (Flow::Continue, progress),
                Err(error) => {
                    life.diagnostic(&Failure::Pump(error));
                    ctx.close_after();
                    (Flow::Closed, Progress::new(progress.head, Body::None))
                }
            }
        }
        error::Admission::Closed => (Flow::Closed, Progress::default()),
        error::Admission::Rejected(cause) => {
            ctx.reject(conn::Failure::Write(egress::Failure::Capacity(cause)));
            (Flow::Closed, Progress::default())
        }
    }
}

pub(super) fn activate<'w, 'd: 'w, ID, W, L, D>(
    response: &mut output::raw::Response<'d, D::Activity, L::Session>,
    worker: &mut Worker<'_, D, L>,
    ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
    driver: &mut driver::Local<'d>,
    polling: bool,
) where
    ID: Identity,
    W: wire::Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: session::Dispatch<'d, ID, W, L>,
{
    if !output::Activity::is_active(&response.active)
        || (!polling && ctx.pending() == Pending::Present)
    {
        return;
    }
    let _ = worker.app.as_mut().poll::<true>(
        response,
        &mut output::raw::Turn {
            life: worker.life,
            clock: worker.clock,
            ctx,
            driver,
            polling,
        },
    );
}

pub(super) fn send<'w, 'd: 'w, ID, W, L, D>(
    session: &mut Conn<'d, D::Request, D::Activity, L::Session, D::Switch>,
    worker: &mut Worker<'_, D, L>,
    id: conn::Id<'d, ID>,
    ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
    driver: &mut driver::Local<'d>,
    polling: bool,
) -> Progress
where
    ID: Identity,
    W: wire::Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: session::Dispatch<'d, ID, W, L>,
    for<'mode> reserve::Capacity<HEADER_CAPACITY>:
        TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
{
    if output::Activity::is_active(&session.response.active)
        && worker
            .app
            .as_mut()
            .poll::<false>(
                &mut session.response,
                &mut output::raw::Turn {
                    life: worker.life,
                    clock: worker.clock,
                    ctx,
                    driver,
                    polling,
                },
            )
            .is_break()
    {
        return Progress::default();
    }
    if matches!(session.transitions.mode(), switch::Mode::Switching(_))
        || session.response.send(ctx, driver).is_break()
        || !session.can_resume()
        || session.response.connection != Connection::KeepAlive
    {
        return Progress::default();
    }
    let mut tail = pump::Tail::Empty;
    let (flow, progress) = run(session, worker, id, ctx, &[], driver, &mut tail);
    let polling = match flow {
        Flow::Continue => polling,
        Flow::Admitted => true,
        Flow::Closed => return progress,
    };
    activate(&mut session.response, worker, ctx, driver, polling);
    progress
}
