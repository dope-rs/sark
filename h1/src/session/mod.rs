use crate::{
    Cursor, pump,
    server::deadline::{Body, Head, Progress},
    switch::{self, Engine as _},
    wire::{self, head::Connection},
};
use core::{mem::MaybeUninit, ops::ControlFlow, pin::Pin};
use dope::{
    core::driver::{self, route::Identity},
    manifold::network::{
        conn::egress::{self, Pending, exec, reserve},
        listener::conn::{
            Ctx, Failure, Id,
            write::{self, HEADER_CAPACITY, error},
        },
        wire::{Spec, receive::discard},
    },
};
use o3::mem::slot::Occupied;
use sark_core::{life::sequence, manifold::Content};
use sark_http::field::date;

mod check;
mod conn;
pub use conn::Conn;
mod dispatch;
pub mod output;
pub mod raw;
mod request;
mod upgrade;
mod writer;

pub use check::Check;
pub use dispatch::Dispatch;
pub use request::Request;
use request::{extend, fragment};
pub use writer::Writer;
use writer::{MINIMUM, commit_fixed, commit_inline, copied, publish, reject, retire};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Flow {
    Continue,
    Admitted,
    Closed,
}

type Completion = Result<Result<Flow, egress::Failure>, pump::Reject>;

type Slot<
    'out,
    'a,
    'w,
    'd,
    ID,
    W,
    B,
    K,
    M,
    const OWNED: bool = false,
    const MEASURED: bool = false,
> = Occupied<
    'out,
    write::raw::Output<
        'a,
        'w,
        'd,
        ID,
        W,
        B,
        K,
        M,
        reserve::Capacity<HEADER_CAPACITY>,
        <M as exec::Mode>::Bound,
        OWNED,
        MEASURED,
    >,
>;

type Turn<'turn, 'd, D, ID, W, L> = raw::Turn<
    'turn,
    'd,
    <D as Dispatch<'d, ID, W, L>>::Activity,
    <L as sequence::Mode<Id<'d, ID>>>::Session,
    <D as Dispatch<'d, ID, W, L>>::Switch,
    <L as sequence::Mode<Id<'d, ID>>>::Response,
    Id<'d, ID>,
>;

type Scope<'s, 'turn, 'd, D, ID, W, L> =
    raw::RequestScope<'s, <D as Dispatch<'d, ID, W, L>>::Request, Turn<'turn, 'd, D, ID, W, L>, L>;

type Native<'out, 'a, 'w, 'd, D, ID, W, L> = Slot<
    'out,
    'a,
    'w,
    'd,
    ID,
    W,
    Content<'d, <D as Dispatch<'d, ID, W, L>>::Frame>,
    <L as sequence::Mode<Id<'d, ID>>>::TransportTag,
    <D as Dispatch<'d, ID, W, L>>::Mode,
>;

type Step<N> = ControlFlow<Completion, N>;

type Drive<'a, 'ctx, 'w, 'd, ID, W, B, K, M, L> =
    output::raw::Turn<'a, 'd, L, Ctx<'ctx, 'w, 'd, ID, W, Content<'d, B>, K, M>>;

pub struct Worker<'a, D, L> {
    pub app: Pin<&'a mut D>,
    pub life: &'a mut L,
    pub clock: &'a date::Clock,
}

impl<D, L> Worker<'_, D, L> {
    fn run<'w, 'd: 'w, ID, W>(
        &mut self,
        session: &mut Conn<'d, D::Request, D::Activity, L::Session, D::Switch>,
        id: Id<'d, ID>,
        ctx: &mut Ctx<'_, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        mut fresh: &[u8],
        driver: &mut driver::Local<'d>,
        tail: &mut pump::Tail<<D::Switch as switch::Engine<'d>>::Staged>,
    ) -> (Flow, Progress)
    where
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<Id<'d, ID>, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        let app = &mut self.app;
        let life = &mut *self.life;
        let clock = self.clock;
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
                                pump::Operation::Append.write(&mut session.recv, rest)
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
                match op.write(&mut session.recv, fresh) {
                    Ok(()) => return (Flow::Continue, Progress::default()),
                    Err(error) => error,
                }
            };
            life.diagnostic(&wire::Failure::Pump(error));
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
                if let Err(error) = pump::Operation::Prepare.write(&mut session.recv, fresh) {
                    drop(native);
                    ctx.close_after();
                    life.diagnostic(&wire::Failure::Pump(error));
                    return (Flow::Closed, Progress::default());
                }
                Cursor::Buffered(&mut session.recv)
            };
            let mut turn = raw::Turn {
                clock,
                id,
                receive: &mut session.receive,
                writer: Writer {
                    capture: L::Response::default(),
                    connection: session.response.connection,
                    output: &mut session.response,
                    checkpoint: 0,
                    remaining: 32,
                },
                transitions: &mut session.transitions,
                tail,
                origin: fresh.len(),
                progress: Progress::default(),
            };
            let result = 'dispatch: {
                while turn.writer.remaining != 0 {
                    let written = native.written();
                    if written.get() > (HEADER_CAPACITY - MINIMUM) as u32
                        || matches!(turn.writer.connection, Connection::Close)
                        || (input.as_ref().is_empty() && !session.state.has_work())
                    {
                        break;
                    }
                    turn.writer.remaining -= 1;
                    turn.progress.head = Head::Ready;
                    turn.writer.checkpoint = written.into_usize();
                    match app.as_mut().dispatch(
                        &mut input,
                        &mut session.state,
                        &mut turn,
                        life,
                        native,
                    ) {
                        ControlFlow::Continue(next) => native = next,
                        ControlFlow::Break(result) => break 'dispatch result,
                    }
                }
                turn.idle(&session.state, &mut input, native, life)
            };
            let raw::Turn {
                receive,
                writer: Writer {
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
                    ctx.reject(Failure::Write(cause));
                    *tail = pump::Tail::Empty;
                    return (Flow::Closed, Progress::default());
                }
                Err(error) => {
                    ctx.close_after();
                    life.diagnostic(&wire::Failure::Pump(error));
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
                match pump::Operation::Append.write(&mut session.recv, fresh) {
                    Ok(()) => (Flow::Continue, progress),
                    Err(error) => {
                        life.diagnostic(&wire::Failure::Pump(error));
                        ctx.close_after();
                        (Flow::Closed, Progress::new(progress.head, Body::None))
                    }
                }
            }
            error::Admission::Closed => (Flow::Closed, Progress::default()),
            error::Admission::Rejected(cause) => {
                ctx.reject(Failure::Write(egress::Failure::Capacity(cause)));
                (Flow::Closed, Progress::default())
            }
        }
    }

    fn poll<'w, 'd: 'w, const ACTIVATE: bool, ID, W>(
        &mut self,
        response: &mut output::raw::Response<'d, D::Activity, L::Session>,
        ctx: &mut Ctx<'_, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        driver: &mut driver::Local<'d>,
        polling: bool,
    ) -> ControlFlow<()>
    where
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<Id<'d, ID>, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L>,
    {
        if !output::Activity::is_active(&response.active)
            || (ACTIVATE && !polling && ctx.pending() == Pending::Present)
        {
            return ControlFlow::Continue(());
        }
        self.app.as_mut().poll::<ACTIVATE>(
            response,
            &mut output::raw::Turn {
                life: self.life,
                clock: self.clock,
                ctx,
                driver,
                polling,
            },
        )
    }

    fn send<'w, 'd: 'w, ID, W>(
        &mut self,
        session: &mut Conn<'d, D::Request, D::Activity, L::Session, D::Switch>,
        id: Id<'d, ID>,
        ctx: &mut Ctx<'_, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        driver: &mut driver::Local<'d>,
        polling: bool,
    ) -> Progress
    where
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<Id<'d, ID>, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        if self
            .poll::<false, _, _>(&mut session.response, ctx, driver, polling)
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
        let (flow, progress) = self.run(session, id, ctx, &[], driver, &mut tail);
        let polling = match flow {
            Flow::Continue => polling,
            Flow::Admitted => true,
            Flow::Closed => return progress,
        };
        let _ = self.poll::<true, _, _>(&mut session.response, ctx, driver, polling);
        progress
    }
}
