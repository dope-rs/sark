use core::convert::Infallible;
use dope::manifold::network::listener::native;
use o3::buffer::resident;
use std::{fmt, marker, pin};

use crate::block::Plan;
use crate::{
    conn::{Error, config, ingress::PrefacePhase, machine::ops},
    server::{
        self,
        app::{
            self,
            link::{self, Wire as _},
        },
        runtime::{self, input},
        task::{Transport, timers},
    },
    stream::Key,
};
use dope::core::{
    driver,
    driver::{Seed, route::Identity, schedule::clock},
};
use dope::manifold::app::receive::{self, limits::Budget};
use dope::manifold::network::{
    conn::{
        egress::{self, exec},
        slot::types::CloseGate,
    },
    listener::{
        conn::{Bundle, Ctx, Id, Ref},
        handler,
    },
    wire::{self, receive::scoped, terminal},
};
use handler::{Application, events, failures};
use o3::{
    buffer::{bytes, segments},
    mem::slot,
};
use sark_core::{
    deadline::control,
    life::{exchange, mode, owners, session::report::Report},
    manifold::schedule,
};
use sark_http::{field::date, owner::Effect, payload::compress::dynamic::hash, preface::Prefix};

mod flow;
pub mod modes;
mod state;

pub use state::State;

type Wire<'d, W, ID> = marker::PhantomData<fn() -> (W, ID, &'d ())>;

type Carrier<'d, ID, A> =
    server::Connection<'d, <A as app::Spec<'d, ID>>::Fields, <A as app::Spec<'d, ID>>::Evidence>;

#[pin_project::pin_project]
pub struct App<'d, ID, A, W, P, M, D>
where
    ID: Identity + 'd,
    A: app::Spec<'d, ID>,
    D: timers::Policy<'d>,
{
    #[pin]
    pub(in crate::server) app: A,
    pub(in crate::server) plan: server::Plan<Budget, A::Config, config::Validated<Plan>>,
    pub(in crate::server) execution: A::Work,
    pub(in crate::server) mode: M,
    pub(in crate::server) deadlines: D,
    pub(in crate::server) fault: P,
    pub(in crate::server) clock: date::Sampled,
    wire: Wire<'d, W, ID>,
}

impl<'d, ID: Identity + 'd, A: app::Spec<'d, ID>, W, P, M, D: timers::Policy<'d>>
    App<'d, ID, A, W, P, M, D>
{
    pub fn new(
        app: A,
        plan: server::Plan<Budget, A::Config, config::Validated<Plan>>,
        mode: M,
        timer: D,
        fault: P,
    ) -> Self {
        Self {
            app,
            plan,
            execution: A::Work::default(),
            mode,
            deadlines: timer,
            fault,
            clock: date::Sampled::default(),
            wire: marker::PhantomData,
        }
    }
}

impl<'d, ID: Identity + 'd, A: app::Spec<'d, ID>, W, P, M>
    App<'d, ID, A, W, P, M, control::Disabled>
{
    pub fn with_timer<D: timers::Policy<'d>>(self, timer: D) -> App<'d, ID, A, W, P, M, D> {
        App {
            app: self.app,
            plan: self.plan,
            execution: self.execution,
            mode: self.mode,
            deadlines: timer,
            fault: self.fault,
            clock: self.clock,
            wire: self.wire,
        }
    }
}

impl<'d, ID, A, W, P> App<'d, ID, A, W, P, mode::Disabled, control::Disabled>
where
    ID: Identity + 'd,
    A: app::Spec<'d, ID, Config = ()>,
{
    pub fn plain(app: A, plan: server::Plan, fault: P) -> Result<Self, config::Error> {
        let layout = app.layout(&());
        let minimum = plan.resident_len();
        let machine = plan.build_for(layout.streams())?;
        let protocol = config::Validated::new(machine)?;
        let per = crate::INGRESS_RETENTION
            .try_limit(layout.bytes())
            .map_err(config::Error::IngressBudgetOverflow)?;
        Ok(Self::new(
            app,
            server::Plan {
                config: (),
                receive: Budget::new(per, minimum),
                protocol,
            },
            mode::Disabled(()),
            control::Disabled,
            fault,
        ))
    }
}

impl<'d, ID, A, W, P> App<'d, ID, A, W, P, mode::Disabled, control::Disabled>
where
    ID: Identity + 'd,
    A: app::Spec<'d, ID, Config = server::Config>,
{
    pub fn try_sync(app: A, plan: server::Plan, fault: P) -> Result<Self, config::Error> {
        let protocol = config::Validated::new(plan.build()?)?;
        let minimum = plan.resident_len();
        let config = plan.config();
        let layout = app.layout(&config);
        let per = crate::INGRESS_RETENTION
            .try_limit(layout.bytes())
            .map_err(config::Error::IngressBudgetOverflow)?;
        Ok(Self::new(
            app,
            server::Plan {
                config,
                receive: Budget::new(per, minimum),
                protocol,
            },
            mode::Disabled(()),
            control::Disabled,
            fault,
        ))
    }
}

type Link<'a, 'w, 'd, ID, A> = Ctx<
    'a,
    'w,
    'd,
    Bundle<
        'd,
        ID,
        <A as Application<'w, 'd, ID>>::Wire,
        <A as Application<'w, 'd, ID>>::Egress,
        <A as Application<'w, 'd, ID>>::EgressTag,
        <A as Application<'w, 'd, ID>>::EgressMode,
        <<A as Application<'w, 'd, ID>>::Native as native::Policy>::Connection<'d>,
    >,
>;

pub trait Http1<'w, 'd: 'w, ID: Identity>: Application<'w, 'd, ID> {
    type TransportTag;
    fn prefixed(prefix: Prefix) -> Self::Conn;
    fn receive_head<'s>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: Link<'_, 'w, 'd, ID, Self>,
        head: scoped::Head<'s, 'w, 'd, Self::Wire, ID::Path>,
        driver: &mut driver::Local<'d>,
    ) -> Result<receive::Outcome, scoped::Pending<'s>>;
}

impl<'d, ID: Identity + 'd, A: app::Spec<'d, ID>, P>
    App<'d, ID, A, wire::Identity, P, mode::Disabled, control::Disabled>
{
    pub fn cleartext<'w, H>(mut self, http: H, budget: Budget) -> modes::Cleartext<H, Self>
    where
        'd: 'w,
        H: Http1<'w, 'd, ID>,
    {
        self.plan.receive = self.plan.receive.max(budget);
        modes::Cleartext { http, h2: self }
    }
}

impl<'d, ID, A, W, P, M, D> failures::Build<App<'d, ID, A, W, P, M, D>> for runtime::Build<A::Build>
where
    ID: Identity + 'd,
    A: app::Spec<'d, ID>,
    A::Build: fmt::Debug,
    W: wire::Spec + 'd,
    P: Report<Id<'d, ID>, Key, Error, Sink: link::Wire<'d, W, ID, runtime::Build<A::Build>>>,
    M: Transport<'d, ID>,
    D: timers::Policy<'d>,
{
    fn rejected(self, app: pin::Pin<&mut App<'d, ID, A, W, P, M, D>>) {
        let this = app.project();
        if A::FAULT {
            if let Some(sink) = this.fault.sink() {
                sink.construction(self);
            }
        } else {
            match self {
                runtime::Build::App(cause) => this.mode.diagnostic(&cause),
                runtime::Build::Connection(cause) => {
                    this.mode
                        .diagnostic(&runtime::Build::<Infallible>::Connection(cause))
                }
                runtime::Build::Deadlines(cause) => {
                    this.mode
                        .diagnostic(&runtime::Build::<Infallible>::Deadlines(cause))
                }
            }
        }
    }
}

impl<'w, 'd: 'w, ID, A, W, P, M, D> handler::Application<'w, 'd, ID> for App<'d, ID, A, W, P, M, D>
where
    ID: Identity + 'd,
    A: app::Spec<'d, ID>,
    A::Build: fmt::Debug,
    W: wire::Spec + 'd,
    P: Report<Id<'d, ID>, Key, Error, Sink: link::Wire<'d, W, ID, runtime::Build<A::Build>>>,
    M: Transport<'d, ID>,
    D: timers::Policy<'d, State: control::State<'d, Key, Due: Into<A::Due>>>,
{
    type Conn = State<'d, ID, A, D>;
    type Build = runtime::Build<A::Build>;
    type Wire = W;
    type Native = native::Fixed;
    type WireFailure = Self;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = segments::raw::Data<'d, (), Infallible>;
    type EgressTag = M::Tag;
    type EgressMode = exec::Guaranteed<A::Egress>;
    type Input = receive::Delivery<receive::Scoped, true, true>;
    type Peer = ();
    const NOTIFY: bool = true;
    const TIMING: handler::Timing = if D::ENABLED || A::TIMING {
        handler::Timing::Managed
    } else {
        handler::Timing::Disabled
    };

    fn connection(
        self: pin::Pin<&Self>,
        seed: &Seed,
        (): (),
        budget: &resident::Budget<'d, ID::Path>,
    ) -> Result<Self::Conn, Self::Build> {
        let this = self.get_ref();
        State::try_new(
            &this.app,
            &this.plan,
            &this.deadlines,
            hash::Seed::new(seed),
            PrefacePhase::Magic,
            *budget,
        )
    }

    fn accept<'e>(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        conn: Link<'e, 'w, 'd, ID, Self>,
    ) -> receive::Outcome {
        let this = self.project();
        this.app.as_ref().accept(conn.id(), this.mode)
    }

    fn is_blocked(
        self: pin::Pin<&Self>,
        state: &Self::Conn,
        _: Ref<'_, 'w, 'd, ID, W>,
        pending: egress::Pending,
    ) -> bool {
        state.carrier.is_blocked()
            && (state.carrier.protocol().queued() != 0
                || matches!(pending, egress::Pending::Present))
    }

    fn close_gate(
        self: pin::Pin<&Self>,
        state: &Self::Conn,
        conn: Ref<'_, 'w, 'd, ID, W>,
    ) -> CloseGate {
        if state.carrier.protocol().queued() == 0 || conn.is_terminal() {
            CloseGate::Immediate
        } else {
            CloseGate::Deferred
        }
    }

    fn deadline(self: pin::Pin<&Self>, _: clock::Clock<'_, 'd>) -> Option<clock::Deadline<'d>> {
        None
    }

    fn timeout<'e>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Link<'e, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d> {
        flow::turn::<true, _, _, _, _, _, _, _>(
            self,
            state,
            &mut conn,
            driver,
            None,
            schedule::Egress::Unchanged,
        )
    }

    fn drain<'e>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Link<'e, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Drain {
        let activity = State::<'d, ID, A, D>::activity(&state.app, &state.carrier);
        let drain = ops::Drain::begin(state.carrier.egress(), activity);
        let complete =
            matches!(drain, ops::Drain::Complete) || state.carrier.state().lifecycle().is_closing();
        let this = self.project();
        if state.carrier.protocol().queued() != 0 || complete {
            flow::flush::<ID, A, W, P, M, D, _>(
                &state.app,
                &mut state.carrier,
                &mut conn,
                driver,
                None,
                this.mode,
                this.fault,
            );
        }
        if complete {
            handler::Drain::Complete
        } else {
            handler::Drain::Pending
        }
    }

    fn receive<'s, 'e, I: bytes::TryRetain>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Link<'e, 'w, 'd, ID, Self>,
        chunk: Option<scoped::Head<'s, 'w, 'd, W, ID::Path>>,
        driver: &mut driver::Local<'d>,
    ) -> Result<receive::Outcome, scoped::Pending<'s>>
    where
        'w: 's,
    {
        let mut source = input::raw::Source::new(chunk);
        flow::turn::<false, _, _, _, _, _, _, _>(
            self,
            state,
            &mut conn,
            driver,
            Some(&mut source),
            schedule::Egress::Unchanged,
        );
        source.settle()
    }

    fn released(
        self: pin::Pin<&mut Self>,
        id: Id<'d, ID>,
        egress: slot::Occupied<'_, Self::Egress>,
        tag: Self::EgressTag,
        cause: handler::Disposition,
    ) {
        if let Some(effect) = M::release(egress, tag, cause) {
            owners::Projection::new(self.project().mode).apply(Effect::new(
                exchange::Id::new(id, *effect.key()),
                effect.charge(),
                effect.change(),
            ));
        }
    }

    fn retention(&self) -> Budget {
        self.plan.receive
    }
}

impl<'w, 'd: 'w, ID, A, W, P, M, D> events::Activity<'w, 'd, ID, Self>
    for App<'d, ID, A, W, P, M, D>
where
    ID: Identity + 'd,
    A: app::Spec<'d, ID>,
    A::Build: fmt::Debug,
    W: wire::Spec + 'd,
    P: Report<Id<'d, ID>, Key, Error, Sink: link::Wire<'d, W, ID, runtime::Build<A::Build>>>,
    M: Transport<'d, ID>,
    D: timers::Policy<'d, State: control::State<'d, Key, Due: Into<A::Due>>>,
{
    fn wake(
        self: pin::Pin<&mut Self>,
        state: &mut State<'d, ID, A, D>,
        mut conn: Link<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        let egress = match reason {
            events::Wake::Activate => schedule::Egress::Unchanged,
            events::Wake::Sent => schedule::Egress::Released,
            events::Wake::Eof(_) | events::Wake::Discarded => return,
        };
        flow::turn::<false, _, _, _, _, _, _, _>(self, state, &mut conn, driver, None, egress);
    }
}

impl<'w, 'd: 'w, ID, A, W, P, M, D> events::Closing<'w, 'd, ID, Self> for App<'d, ID, A, W, P, M, D>
where
    ID: Identity + 'd,
    A: app::Spec<'d, ID>,
    A::Build: fmt::Debug,
    W: wire::Spec + 'd,
    P: Report<Id<'d, ID>, Key, Error, Sink: link::Wire<'d, W, ID, runtime::Build<A::Build>>>,
    M: Transport<'d, ID>,
    D: timers::Policy<'d, State: control::State<'d, Key, Due: Into<A::Due>>>,
{
    fn closing(
        self: pin::Pin<&mut Self>,
        state: &mut State<'d, ID, A, D>,
        end: events::End<'_, 'd, ID>,
    ) {
        match end {
            events::End::Closing { id, .. } => {
                let this = self.project();
                this.app
                    .closing(&mut state.app, &mut state.carrier, id, this.mode);
            }
            events::End::Retired(conn) => {
                let this = self.project();
                this.app
                    .as_ref()
                    .retired(&state.app, &state.carrier, conn.id(), this.mode);
            }
        }
    }
}

impl<'w, 'd: 'w, ID, A, W, P, M, D> failures::Policy<'w, 'd, Self, ID>
    for App<'d, ID, A, W, P, M, D>
where
    ID: Identity + 'd,
    A: app::Spec<'d, ID>,
    W: wire::Spec + 'd,
    D: timers::Policy<'d>,
    Self: handler::Application<'w, 'd, ID, Wire = W>,
    P: Report<Id<'d, ID>, Key, Error, Sink: link::Wire<'d, W, ID, runtime::Build<A::Build>>>,
{
    fn open_failed(app: pin::Pin<&mut Self>, cause: failures::Open<'w, W>) {
        if let (failures::Open::Wire(cause), Some(sink)) = (cause, app.project().fault.sink()) {
            sink.open(cause);
        }
    }

    fn wire_failed<'e>(
        app: pin::Pin<&mut Self>,
        _: &mut <Self as handler::Application<'w, 'd, ID>>::Conn,
        conn: Link<'e, 'w, 'd, ID, Self>,
        cause: terminal::Error<'w, W>,
    ) {
        if let Some(sink) = app.project().fault.sink() {
            sink.wire(conn.id(), cause);
        }
    }
}
