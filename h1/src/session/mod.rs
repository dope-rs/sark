use crate::{
    Bound, Content, Cursor, Egress, pump,
    server::deadline::{self, Body, Head, Progress},
    switch,
    wire::{Failure::Pump, head::Connection, parsing::Reason, recv::BODY_CAPACITY},
};
use core::{
    mem::MaybeUninit,
    ops::{ControlFlow, RangeTo},
    pin::Pin,
};
use dope::{
    core::{
        driver::{self, route::Identity, schedule::app},
        io::transfer,
    },
    manifold::network::{
        conn::{
            Stated,
            egress::{self, exec, reserve},
        },
        listener::conn::{
            Bundle, Ctx, Failure, Id,
            write::{self, HEADER_CAPACITY, error},
        },
        wire::{self, receive::discard},
    },
};
use o3::{
    buffer::{self, write::consume},
    mem::{Rejected, slot::Occupied},
};
use sark_core::{
    duplex::{self, machine},
    life::sequence,
};
use sark_http::{field::date, h1::head};

mod check;
mod conn;
mod dispatch;
pub use conn::Conn;
pub mod output;
mod request;
pub mod serve;
mod upgrade;
mod writer;

pub use check::Check;
pub use dispatch::Dispatch;
use output::Polling;
pub use request::Request;
pub use writer::Writer;
use writer::{MINIMUM, commit_bytes, copied, publish, recorded_bytes, reject, retire};

pub enum Flow<'turn, 'd> {
    Continue,
    Admitted(Option<app::Lease<'turn, 'd>>),
    CloseAfter(Stated),
    Closed,
}

type Completion<'turn, 'd> = Result<Result<Flow<'turn, 'd>, egress::Failure>, pump::Reject>;

type Checked<'a, 'c, 'f> = buffer::raw::Input<&'a mut Cursor<'c, 'f>, RangeTo<usize>>;
type Prefix<'a, 'c, 'f> =
    Result<Checked<'a, 'c, 'f>, Rejected<&'a mut Cursor<'c, 'f>, consume::Error>>;

type Slot<'out, 'turn, 'a, 'w, 'd, X, G = Bound<'d, X>> =
    Occupied<'out, Egress<'turn, 'a, 'w, 'd, X, G>>;

type BodySlot<'out, 'turn, 'a, 'w, 'd, X, G = Bound<'d, X>, const COUNT: usize = 0> =
    write::Staged<'out, 'turn, 'a, 'w, 'd, X, G, true, COUNT>;

type Lane<'d, D, ID, W, L> = Bundle<
    'd,
    ID,
    W,
    Content<'d, <D as Dispatch<'d, ID, W, L>>::Frame>,
    <L as sequence::Mode<Id<'d, ID>>>::TransportTag,
    <D as Dispatch<'d, ID, W, L>>::Mode,
    <D as Dispatch<'d, ID, W, L>>::Connection,
>;

type Context<'a, 'w, 'd, D, ID, W, L> = Ctx<'a, 'w, 'd, Lane<'d, D, ID, W, L>>;

type Turn<'turn, 'd, D, ID, W, L> = serve::Turn<
    'turn,
    'd,
    <D as Dispatch<'d, ID, W, L>>::Activity,
    <L as sequence::Mode<Id<'d, ID>>>::Session,
    <D as Dispatch<'d, ID, W, L>>::Switch,
    <L as sequence::Mode<Id<'d, ID>>>::Response,
    Id<'d, ID>,
>;

type Scope<'s, 'turn, 'd, D, ID, W, L> = serve::RequestScope<'s, Turn<'turn, 'd, D, ID, W, L>, L>;

type Output<'turn, 'a, 'w, 'd, D, ID, W, L> = Egress<'turn, 'a, 'w, 'd, Lane<'d, D, ID, W, L>>;

type Native<'out, 'turn, 'a, 'w, 'd, D, ID, W, L> =
    Occupied<'out, Output<'turn, 'a, 'w, 'd, D, ID, W, L>>;

#[repr(transparent)]
pub struct Admitted<N, const ROOM: usize = { writer::MINIMUM }>(pub(crate) N);

impl<N> Admitted<N, 0> {
    pub const fn new(output: N) -> Self {
        Self(output)
    }
}

impl<N, const ROOM: usize> Admitted<N, ROOM> {
    pub fn into_inner(self) -> N {
        self.0
    }
}

type Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L> =
    output::Loan<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>;

type Step<'step, 'turn, 'd> =
    ControlFlow<output::Done<'step, 'turn, 'd>, output::Proof<'step, true>>;

type Drive<'a, 'ctx, 'w, 'd, D, ID, W, L> =
    output::Turn<'a, 'd, L, Context<'ctx, 'w, 'd, D, ID, W, L>>;

const LINE_REREAD: usize = 8192;

pub struct Worker<'a, D, L> {
    pub app: Pin<&'a mut D>,
    pub life: &'a mut L,
    pub clock: &'a date::Clock,
}

enum Run {
    Continue,
    Polled,
    Closed,
}

enum Resume<'d> {
    Idle,
    Input,
    Reason(Reason<'d>),
}

enum Sent<'d> {
    Poll,
    Resume(Resume<'d>),
}

pub struct AfterSend<'d> {
    mode: switch::Mode,
    sent: Sent<'d>,
}

impl<D, L> Worker<'_, D, L> {
    pub fn sent<'w, 'd: 'w, ID, W, Duplex>(
        &mut self,
        session: &mut Conn<'d, D::Request, D::Activity, L::Session, D::Switch>,
        mut ctx: Context<'_, 'w, 'd, D, ID, W, L>,
        driver: &mut driver::Local<'d>,
        selected: AfterSend<'d>,
    ) where
        ID: Identity,
        W: wire::Spec + 'd,
        L: deadline::Mode<'d, ID, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Switch: switch::Engine<'d, Live = machine::Machine<'d, Duplex>>>,
        Duplex: duplex::Session<'d>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        use switch::Engine as _;
        if D::Switch::SCRATCH != 0 && !matches!(selected.mode, switch::Mode::Http) {
            let wake = ctx.control().wake_target();
            ctx = match ctx.try_drain() {
                Ok(mut drained) => {
                    if matches!(session.drained(&mut drained), machine::Progress::Turn) {
                        wake.wake();
                    }
                    return;
                }
                Err(ctx) => ctx,
            };
        }
        let id = ctx.id();
        let now = self.life.begin(driver.driver_ref().clock().now());
        let progress =
            self.send::<false, _, _>(session, id, &mut ctx, driver, selected.mode, selected.sent);
        if let Err(cause) = self
            .life
            .finish(id, now, progress.head, progress.body)
            .try_apply(&mut ctx, now)
        {
            ctx.reject(Failure::Deadline(cause));
        }
    }

    fn run<'turn, 'w, 'd: 'w, ID, W>(
        &mut self,
        session: &mut Conn<'d, D::Request, D::Activity, L::Session, D::Switch>,
        id: Id<'d, ID>,
        ctx: &mut Context<'turn, 'w, 'd, D, ID, W, L>,
        mut fresh: &[u8],
        driver: &mut driver::Local<'d>,
        tail: &mut pump::Tail<<D::Switch as switch::Engine<'d>>::Staged>,
    ) -> (Run, Progress)
    where
        ID: Identity,
        W: wire::Spec + 'd,
        L: sequence::Mode<Id<'d, ID>, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        let (flow, progress) = 'run: {
            let app = &mut self.app;
            let life = &mut *self.life;
            let clock = self.clock;
            let origin = fresh.len();
            if let Some(prefix) = session.prefix.take()
                && let Err(error) =
                    pump::Operation::Prepare.write(&mut session.recv, prefix.as_ref())
            {
                life.diagnostic(&Pump(error));
                ctx.close_after(Stated::Capacity);
                break 'run (Flow::Closed, Progress::default());
            }
            'ready: {
                let error = 'buffer: {
                    if !output::Activity::is_active(&session.response.active) {
                        if session.response.connection == Connection::Close
                            || session.response.reason.is_some()
                        {
                            session.receive.discard -= fresh.len().min(session.receive.discard);
                            break 'run (Flow::Continue, Progress::default());
                        }
                        if session.receive.discard != 0 {
                            let take = fresh.len().min(session.receive.discard);
                            fresh = &fresh[take..];
                            if fresh.is_empty() {
                                session.receive.discard -= take;
                                let head = if session.receive.discard == 0 {
                                    Head::Ready
                                } else {
                                    Head::Unchanged
                                };
                                break 'run (Flow::Continue, Progress::new(head, Body::None));
                            }
                            if !session.recv.is_empty() || fresh.len() > BODY_CAPACITY {
                                if let Err(error) =
                                    pump::Operation::Append.write(&mut session.recv, fresh)
                                {
                                    break 'buffer error;
                                }
                                fresh = &[];
                            }
                            session.receive.discard = 0;
                        }
                        if session.receive.partial {
                            let kept = session.recv.as_ref();
                            let total = kept.len().saturating_add(fresh.len());
                            let lined = kept.last() != Some(&b'\r')
                                && (kept.len() > LINE_REREAD || kept.contains(&b'\n'));
                            if lined && total <= head::MAX_BYTES && !fresh.contains(&b'\n') {
                                if let Err(error) =
                                    pump::Operation::Append.write(&mut session.recv, fresh)
                                {
                                    break 'buffer error;
                                }
                                break 'run (
                                    Flow::Continue,
                                    Progress::new(Head::Pending, Body::None),
                                );
                            }
                            session.receive.partial = false;
                        }
                        break 'ready;
                    }
                    match pump::Operation::Task.write(&mut session.recv, fresh) {
                        Ok(()) => break 'run (Flow::Continue, Progress::default()),
                        Err(error) => error,
                    }
                };
                life.diagnostic(&Pump(error));
                ctx.close_after(Stated::Capacity);
                break 'run (Flow::Closed, Progress::default());
            }
            let cause = 'admit: {
                let mut backing = MaybeUninit::uninit();
                let native = match write::Turn::try_admit::<true>(ctx, driver, &mut backing) {
                    Ok(native) => native,
                    Err(cause) => break 'admit cause,
                };
                if fresh.is_empty() && session.recv.is_empty() && !session.state.has_work() {
                    drop(write::Turn::finish(native, write::End::Open));
                    *tail = pump::Tail::Empty;
                    session.response.connection = Connection::KeepAlive;
                    let mut progress = Progress::default();
                    if session.state.has_input() {
                        progress.head = Head::Body;
                    }
                    break 'run (Flow::Continue, progress);
                }
                let mut input = if session.recv.is_empty() {
                    Cursor::Borrowed((&mut session.recv, fresh))
                } else {
                    if let Err(error) = pump::Operation::Prepare.write(&mut session.recv, fresh) {
                        drop(native);
                        ctx.close_after(Stated::Capacity);
                        life.diagnostic(&Pump(error));
                        break 'run (Flow::Closed, Progress::default());
                    }
                    Cursor::Buffered(&mut session.recv)
                };
                let mut turn = serve::Turn {
                    clock,
                    id,
                    receive: &mut session.receive,
                    writer: Writer {
                        capture: L::Response::default(),
                        connection: Connection::KeepAlive,
                        output: &mut session.response,
                        checkpoint: 0,
                        remaining: 32,
                    },
                    transitions: &mut session.transitions,
                    tail,
                    origin,
                    progress: Progress::default(),
                };
                let result = dispatch::run(
                    app.as_mut(),
                    &mut input,
                    &mut session.state,
                    &mut turn,
                    life,
                    native,
                );
                let serve::Turn {
                    receive,
                    writer:
                        Writer {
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
                    Ok(Ok(Flow::Closed)) => break 'run (Flow::Closed, Progress::default()),
                    Ok(Ok(flow)) => flow,
                    Ok(Err(cause)) => {
                        ctx.reject(Failure::Write(cause));
                        *tail = pump::Tail::Empty;
                        break 'run (Flow::Closed, Progress::default());
                    }
                    Err(error) => {
                        ctx.close_after(Stated::Capacity);
                        life.diagnostic(&Pump(error));
                        break 'run (Flow::Closed, Progress::default());
                    }
                };
                if let Flow::CloseAfter(cause) = flow {
                    ctx.close_after(cause);
                }
                if let Some(prefix) = transfer::NonZero::try_new(receive.discard)
                    && matches!(ctx.try_discard(prefix), discard::Start::Started)
                {
                    receive.discard = 0;
                }
                break 'run (flow, progress);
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
                            life.diagnostic(&Pump(error));
                            ctx.close_after(Stated::Capacity);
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
        };
        let result = match flow {
            Flow::Admitted(work) => {
                let _ = self.poll::<true, _, _>(
                    &mut session.response,
                    ctx,
                    driver,
                    Polling::from_work(work),
                );
                Run::Polled
            }
            Flow::Continue | Flow::CloseAfter(_) => Run::Continue,
            Flow::Closed => Run::Closed,
        };
        (result, progress)
    }

    fn poll<'turn, 'w, 'd: 'w, const ACTIVATE: bool, ID, W>(
        &mut self,
        response: &mut output::Response<'d, D::Activity, L::Session>,
        ctx: &mut Context<'turn, 'w, 'd, D, ID, W, L>,
        driver: &mut driver::Local<'d>,
        polling: Polling<'turn, 'd>,
    ) -> ControlFlow<()>
    where
        ID: Identity,
        W: wire::Spec + 'd,
        L: sequence::Mode<Id<'d, ID>, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L>,
    {
        self.app.as_mut().poll::<ACTIVATE>(
            response,
            &mut output::Turn {
                life: self.life,
                clock: self.clock,
                ctx,
                driver,
            },
            polling,
        )
    }

    fn send<'w, 'd: 'w, const POLL: bool, ID, W>(
        &mut self,
        session: &mut Conn<'d, D::Request, D::Activity, L::Session, D::Switch>,
        id: Id<'d, ID>,
        ctx: &mut Context<'_, 'w, 'd, D, ID, W, L>,
        driver: &mut driver::Local<'d>,
        mode: switch::Mode,
        sent: Sent<'d>,
    ) -> Progress
    where
        ID: Identity,
        W: wire::Spec + 'd,
        L: sequence::Mode<Id<'d, ID>, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L>,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
    {
        let resume = match sent {
            Sent::Resume(resume) => resume,
            Sent::Poll => {
                if self
                    .poll::<false, _, _>(&mut session.response, ctx, driver, POLL.into())
                    .is_break()
                {
                    return Progress::default();
                }
                session.next_send(mode)
            }
        };
        match resume {
            Resume::Idle => return Progress::default(),
            Resume::Reason(reason) => {
                session.response.send_reason(reason, ctx, driver);
                return Progress::default();
            }
            Resume::Input => {}
        }
        let mut tail = pump::Tail::Empty;
        let (result, progress) = self.run(session, id, ctx, &[], driver, &mut tail);
        if matches!(result, Run::Continue) {
            let _ = self.poll::<true, _, _>(&mut session.response, ctx, driver, POLL.into());
        }
        progress
    }
}
