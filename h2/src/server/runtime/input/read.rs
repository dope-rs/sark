use crate::{
    frame::numbers,
    server::{
        Config, response,
        task::{self, registry, timers},
    },
    stream,
};
use core::{convert::Infallible, pin};
use dope::{core::driver::route::Identity, manifold::network::listener::conn::Id};
use o3::{
    buffer::{resident, storage::Shared},
    depot::{array::Index, map::direct},
};
use sark_core::life::{self, exchange};
use sark_core::manifold::stream::Boundary;
use sark_http::{
    field::metadata::section::{
        rules,
        state::{RetainedHead, Selected},
    },
    owner::cause,
};
use std::ops::ControlFlow;

use dope::manifold::network::wire;
use sark_core::manifold::{
    schedule,
    server::{
        self, Connection as _,
        drain::{self, Progress},
    },
};

use crate::{
    ServerRole,
    conn::{self, event, machine},
    server::{
        app,
        runtime::input::Turn,
    },
};

pub struct Read<'a, 'work, 'd, A, E, O, H, P, R>
where
    E: event::Evidence,
    A: app::Spec<'d, R>,
{
    pub connection: &'a mut machine::Connection<
        'd, ServerRole, A::Fields, Shared<resident::State<'d>>, rules::RejectPush, E,
    >,
    pub(in crate::server) http: &'a mut H,
    pub turn: app::Turn<'a, 'work, 'd, O>,
    pub egress: schedule::Egress,
    pub report: &'a mut P,
}

impl<'d, A, E, O: Copy, H, P, R> Read<'_, '_, 'd, A, E, O, H, P, R>
where
    E: event::Evidence,
    A: app::Spec<'d, R>,
    P: app::Diagnostic<A::Failure, O>,
    Self: Drain<'d, App = A, Router = R, Evidence = E>,
{
    pub(in crate::server) fn read<'w, W>(
        &mut self,
        app: &mut A,
        state: &mut A::State,
        source: &mut Turn<'_, 'w, 'd, W>,
    ) -> Result<Progress, app::Error<A::Failure>>
    where
        'd: 'w,
        W: wire::Spec,
    {
        if self.connection.status().lifecycle().is_closing() {
            source.discard();
            return Ok(Progress::default());
        }
        if let Err(error) = self.connection.ingress().try_bind(source.budget) {
            source.discard();
            return Err(error.into());
        }
        let result = if self.connection.has_event() || self.connection.is_blocked() {
            self.resume_inner::<W>(app, state)
        } else {
            Ok(Progress::default())
        };
        let result = match result {
            Ok(total) if total.is_exhausted() => return Ok(total),
            Ok(total) => self.drive(app, state, total, Some(&mut *source)),
            Err(error) => Err(error),
        };
        if let Err(error) = &result
            && (!error.connection().is_some_and(conn::Error::is_pressure)
                || !self.connection.is_blocked())
        {
            source.discard();
        }
        result
    }

    pub(in crate::server) fn resume<W: wire::Spec>(
        &mut self,
        app: &mut A,
        state: &mut A::State,
    ) -> Result<Progress, app::Error<A::Failure>> {
        if self.connection.status().lifecycle().is_closing() {
            return Ok(Progress::default());
        }
        self.resume_inner::<W>(app, state)
    }

    fn resume_inner<W: wire::Spec>(
        &mut self,
        app: &mut A,
        state: &mut A::State,
    ) -> Result<Progress, app::Error<A::Failure>> {
        let total = self.drain(app, state, false)?;
        if total.is_exhausted() || !self.connection.is_blocked() {
            return Ok(total);
        }
        self.drive::<W>(app, state, total, None)
    }

    fn drive<'w, W>(
        &mut self,
        app: &mut A,
        state: &mut A::State,
        mut total: Progress,
        mut source: Option<&mut Turn<'_, 'w, 'd, W>>,
    ) -> Result<Progress, app::Error<A::Failure>>
    where
        'd: 'w,
        W: wire::Spec,
    {
        loop {
            let result = match source.as_deref_mut() {
                Some(source) => match source.borrow(self.connection) {
                    ControlFlow::Continue(result) => result,
                    ControlFlow::Break(()) => return Ok(total),
                },
                None => self.connection.ingress().resume(),
            };
            let error = match result {
                Err(error) if error.is_pressure() => error,
                result => {
                    result?;
                    total.merge(self.drain(app, state, false)?);
                    return Ok(total);
                }
            };
            let drained = self.drain(app, state, true)?;
            total.merge(drained);
            if drained.is_exhausted() && self.connection.is_blocked() {
                return Ok(total);
            }
            if drained.is_exhausted() || !drained.has_drained() {
                return Err(error.into());
            }
        }
    }
}

pub enum Event<'d, F: rules::Policy, S> {
    Head {
        message: conn::Message,
        head: RetainedHead<F::Block, Selected<F>>,
    },
    Data {
        selected: S,
        data: event::raw::DataPayload<'d>,
        boundary: Boundary,
    },
    Trailers {
        selected: S,
        head: RetainedHead<F::Block, Selected<F>, ()>,
        boundary: Boundary,
    },
    Reset {
        selected: S,
    },
}

pub trait Calls {
    type Entry;

    fn entry(self, key: crate::stream::Key) -> Option<Self::Entry>;
}

impl Calls for () {
    type Entry = Infallible;

    fn entry(self, _: crate::stream::Key) -> Option<Self::Entry> {
        None
    }
}

impl<'s, T> Calls for &'s mut schedule::Runtime<crate::stream::Key, T, conn::DataBlock, 7> {
    type Entry = schedule::Occupied<'s, crate::stream::Key, T, conn::DataBlock, 7>;

    fn entry(self, key: crate::stream::Key) -> Option<Self::Entry> {
        schedule::Runtime::entry(self, key)
    }
}

pub trait Drain<'d> {
    type App: app::Spec<'d, Self::Router>;
    type Router;
    type Evidence: event::Evidence;

    fn drain(
        &mut self,
        app: &mut Self::App,
        state: &mut <Self::App as app::Spec<'d, Self::Router>>::State,
        retry: bool,
    ) -> Result<Progress, app::Error<<Self::App as app::Spec<'d, Self::Router>>::Failure>>;

    fn next<S: Calls>(
        &mut self,
        events: &mut drain::Events<'_, 'd>,
        calls: S,
    ) -> Result<
        ControlFlow<
            (),
            Option<Event<'d, <Self::App as app::Spec<'d, Self::Router>>::Fields, S::Entry>>,
        >,
        conn::Error,
    >;

    fn poll_wake(&mut self) -> Option<schedule::Wake<crate::stream::Key>>;
}

impl<'d, A, E, O: Copy, P, R> Drain<'d> for Read<'_, '_, 'd, A, E, O, (), P, R>
where
    E: event::Evidence,
    A: app::Spec<'d, R>,
    P: app::Diagnostic<A::Failure, O>,
{
    type App = A;
    type Router = R;
    type Evidence = E;

    fn drain(
        &mut self,
        app: &mut A,
        state: &mut A::State,
        _: bool,
    ) -> Result<Progress, app::Error<A::Failure>> {
        let _reserve = A::reserve(self.turn.work());
        app.drive(state, self)
    }

    fn next<S: Calls>(
        &mut self,
        events: &mut drain::Events<'_, 'd>,
        calls: S,
    ) -> Result<ControlFlow<(), Option<Event<'d, A::Fields, S::Entry>>>, conn::Error>
    {
        use sark_core::manifold::stream::Message as _;

        let Some(event) = events.next(self.connection) else {
            return Ok(ControlFlow::Break(()));
        };
        let event = match event {
            server::Event::Head { message, head } => Event::Head { message, head },
            server::Event::Data { message, data } => {
                let Some(selected) = calls.entry(message.key()) else {
                    drop(data);
                    return Ok(ControlFlow::Continue(None));
                };
                Event::Data {
                    selected,
                    data,
                    boundary: message.boundary(),
                }
            }
            server::Event::Trailers { message, head } => {
                let Some(selected) = calls.entry(message.key()) else {
                    drop(head);
                    return Ok(ControlFlow::Continue(None));
                };
                Event::Trailers {
                    selected,
                    head,
                    boundary: message.boundary(),
                }
            }
            server::Event::Reset {
                stream, retired, ..
            } => {
                let Some(selected) = calls.entry(stream) else {
                    return Ok(ControlFlow::Continue(None));
                };
                drop(retired);
                Event::Reset { selected }
            }
            server::Event::Control | server::Event::Established | server::Event::Retired(_) => {
                return Ok(ControlFlow::Continue(None));
            }
        };
        Ok(ControlFlow::Continue(Some(event)))
    }

    fn poll_wake(&mut self) -> Option<schedule::Wake<crate::stream::Key>> {
        self.connection.poll_wake()
    }
}

impl<'a, 'work, 'd, ID, R, Q, A, P, G> Drain<'d>
    for Read<
        'a,
        'work,
        'd,
        A,
        event::Retirement,
        Id<'d, ID>,
        (
            pin::Pin<&mut R>,
            &mut registry::Table,
            &mut direct::Table<stream::Key, R::Task>,
            &mut task::raw::Requests<'d, R, 9>,
            &mut Q,
            Config,
        ),
        P,
        G,
    >
where
    ID: Identity + 'd,
    R: task::raw::Cases<'d, ID>,
    Q: life::Mode<Id<'d, ID>, stream::Key, Observer: timers::Transitions>,
    A: app::Select<'d, R, G>,
    P: app::Diagnostic<A::Failure, Id<'d, ID>>,
{
    type App = A;
    type Router = G;
    type Evidence = event::Retirement;

    fn next<S: Calls>(
        &mut self,
        events: &mut drain::Events<'_, 'd>,
        calls: S,
    ) -> Result<
        ControlFlow<(), Option<Event<'d, A::Fields, S::Entry>>>,
        conn::Error,
    > {
        use sark_core::manifold::stream::Message as _;
        let (router, tasks, index, requests, mode, limits) = &mut *self.http;
        let (tasks, index, requests, mode, limits) = (
            &mut **tasks,
            &mut **index,
            &mut **requests,
            &mut **mode,
            *limits,
        );
        let Some(mut ready) = self.connection.ready() else {
            return Ok(ControlFlow::Break(()));
        };
        if let Some((key, data, boundary)) = ready.data_stream() {
            if let Some(selected) = calls.entry(key) {
                if events.permit().is_none() {
                    return Ok(ControlFlow::Break(()));
                }
                let data = unsafe { ready.take_data(key, data, boundary) };
                return Ok(ControlFlow::Continue(Some(Event::Data {
                    selected,
                    data,
                    boundary,
                })));
            }
            let selected = requests
                .requests
                .entry(key)
                .map(schedule::Occupied::into_inner);
            if selected
                .as_ref()
                .is_some_and(|entry| entry.lane() == Some(Index::<9>::at::<7>()))
            {
                return Ok(ControlFlow::Break(()));
            }
            if events.permit().is_none() {
                return Ok(ControlFlow::Break(()));
            }
            let data = unsafe { ready.take_data(key, data, boundary) };
            let Some(selected) = selected else {
                data.discard();
                return Ok(ControlFlow::Continue(None));
            };
            let control = task::raw::Requests::<'d, R, 9>::receive(
                selected,
                &mut requests.body_credit,
                self.connection,
                [data],
                boundary,
                self.turn.owner(),
                &mut (router.as_mut(), &mut *tasks, &mut *index, self.turn.wake()),
                limits,
                mode,
                self.report,
            );
            requests.requests.account(control);
            return Ok(ControlFlow::Continue(None));
        }
        if events.permit().is_none() {
            return Ok(ControlFlow::Break(()));
        }
        if Q::ENABLED
            && let Some(cause) = ready.rejection()
        {
            life::Mode::diagnostic(mode, cause);
        }
        let owner = self.turn.owner();
        match drain::Ready::take(ready) {
            server::Event::Head { message, head } => {
                if A::is_request(head.fields()) {
                    if let Some(observer) = mode.observer() {
                        timers::Transitions::cancel(observer, message.key());
                    }
                    return Ok(ControlFlow::Continue(Some(Event::Head { message, head })));
                }
                let key = message.key();
                mode.observe(life::Event::ExchangeOpened(exchange::Id::new(owner, key)));
                if let ControlFlow::Break(code) = A::begin(
                    router.as_mut(),
                    head,
                    requests,
                    tasks,
                    index,
                    mode,
                    limits,
                    &mut self.turn,
                    self.connection,
                    key,
                    message.boundary(),
                    self.report,
                )? {
                    requests.reset(
                        router.as_mut(),
                        self.connection,
                        tasks,
                        index,
                        owner,
                        key,
                        code,
                        mode,
                    );
                }
            }
            server::Event::Trailers { message, head } => {
                if let Some(selected) = calls.entry(message.key()) {
                    return Ok(ControlFlow::Continue(Some(Event::Trailers {
                        selected,
                        head,
                        boundary: message.boundary(),
                    })));
                }
                if matches!(message.boundary(), Boundary::End) {
                    let key = message.key();
                    if let Some(selected) = requests.requests.entry(key) {
                        mode.observe(life::Event::InputFinished(exchange::Id::new(owner, key)));
                        let control = task::raw::Requests::<'d, R, 9>::receive(
                            selected.into_inner(),
                            &mut requests.body_credit,
                            self.connection,
                            [],
                            Boundary::End,
                            owner,
                            &mut (router.as_mut(), &mut *tasks, &mut *index, self.turn.wake()),
                            limits,
                            mode,
                            self.report,
                        );
                        requests.requests.account(control);
                    }
                }
                drop(head);
            }
            server::Event::Reset {
                stream,
                reason,
                retired,
            } => {
                if let Some(selected) = calls.entry(stream) {
                    if let Some(write) = retired {
                        write.release(mode, owner, cause::Staging::PeerRetired);
                    }
                    return Ok(ControlFlow::Continue(Some(Event::Reset { selected })));
                }
                if let Some(observer) = mode.observer() {
                    timers::Transitions::cancel(observer, stream);
                }
                if let Some(write) = retired {
                    write.release(mode, owner, cause::Staging::PeerRetired);
                }
                let call = exchange::Id::new(owner, stream);
                let code = numbers::ErrorCode::from_reason(reason);
                let mut retired = false;
                if let Some(entry) = requests.requests.entry(stream) {
                    unsafe {
                        response::raw::entry::<_, _, _, _, 9, false, false>(
                            entry.into_inner(),
                            &mut requests.body_credit,
                            self.connection,
                            owner,
                            stream,
                            mode,
                            code,
                        );
                    }
                    retired = true;
                }
                if let Some(task) = tasks.take_stream(index, stream) {
                    retired = true;
                    R::cancel(router.as_mut(), task, call, mode);
                }
                if retired {
                    call.retire(mode, life::Outcome::Cancelled);
                }
            }
            server::Event::Data { message, data } => {
                if let Some(selected) = calls.entry(message.key()) {
                    return Ok(ControlFlow::Continue(Some(Event::Data {
                        selected,
                        data,
                        boundary: message.boundary(),
                    })));
                }
                let key = message.key();
                let Some(selected) = requests.requests.entry(key) else {
                    data.discard();
                    return Ok(ControlFlow::Continue(None));
                };
                let control = task::raw::Requests::<'d, R, 9>::receive(
                    selected.into_inner(),
                    &mut requests.body_credit,
                    self.connection,
                    [data],
                    message.boundary(),
                    owner,
                    &mut (router.as_mut(), &mut *tasks, &mut *index, self.turn.wake()),
                    limits,
                    mode,
                    self.report,
                );
                requests.requests.account(control);
            }
            server::Event::Retired(write) => {
                write.release(mode, owner, cause::Staging::PeerRetired);
            }
            server::Event::Established => mode.observe(life::Event::SessionEstablished(owner)),
            server::Event::Control => {}
        }
        Ok(ControlFlow::Continue(None))
    }

    fn poll_wake(&mut self) -> Option<schedule::Wake<stream::Key>> {
        let wake = self.connection.poll_wake()?;
        if self.http.3.requests.wake(wake) != 0 {
            self.turn.wake().wake();
        }
        Some(wake)
    }

    fn drain(
        &mut self,
        app: &mut A,
        state: &mut A::State,
        retry: bool,
    ) -> Result<drain::Progress, app::Error<A::Failure>> {
        let work = self.turn.work();
        let reserve = A::reserve(work);
        let mut progress = app.drive(state, self)?;
        let (router, tasks, index, requests, mode, limits) = &mut *self.http;
        let (tasks, index, requests, mode, limits) = (
            &mut **tasks,
            &mut **index,
            &mut **requests,
            &mut **mode,
            *limits,
        );
        if !A::ENABLED {
            requests.flow_wakes(self.connection);
        }
        if requests
            .pump::<_, _, _, _, _, _, true>(
                self.connection,
                self.turn.owner(),
                &mut (router.as_mut(), &mut *tasks, &mut *index, self.turn.wake()),
                limits,
                work,
                mode,
                self.report,
            )
            .turns
            != 0
        {
            progress.record();
        }
        if self.connection.is_blocked() && requests.requests.has_runnable() {
            if !A::ENABLED {
                requests.flow_wakes(self.connection);
            }
            if requests
                .pump::<_, _, _, _, _, _, false>(
                    self.connection,
                    self.turn.owner(),
                    &mut (router.as_mut(), &mut *tasks, &mut *index, self.turn.wake()),
                    limits,
                    work,
                    mode,
                    self.report,
                )
                .turns
                != 0
            {
                progress.record();
            }
        }
        drop(reserve);
        if retry && !progress.has_drained() && !progress.is_exhausted() {
            progress.merge(requests.batch::<_, _, A, G, _>(
                router.as_mut(),
                self.connection,
                tasks,
                index,
                mode,
                limits,
                &mut self.turn,
                self.report,
            ));
        }
        requests.wakes::<ID, A, G>(self.connection, self.turn.wake(), state);
        Ok(progress)
    }
}
