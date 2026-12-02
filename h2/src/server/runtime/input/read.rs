use std::ops::ControlFlow;

use dope::manifold::network::wire;
use sark_core::manifold::{
    schedule,
    server::{
        self,
        drain::{self, Progress},
    },
};

use crate::{
    conn::{self, event},
    server::{
        app,
        runtime::{
            Connection,
            input::{Fault as _, Turn},
        },
    },
};

pub struct Read<'a, 'work, 'd, A, E, O, H, P, R>
where
    E: event::Evidence,
    A: app::Spec<'d, R>,
{
    pub connection: &'a mut Connection<'d, A, E, R>,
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
        if self.connection.status().is_closing() {
            source.discard();
            return Ok(Progress::default());
        }
        if let Err(error) = self.connection.ingress().try_bind(source.budget) {
            source.discard();
            return Err(error.into());
        }
        let result =
            if self.connection.ingress().has_event() || self.connection.ingress().is_blocked() {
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
                || !self.connection.ingress().is_blocked())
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
        if self.connection.status().is_closing() {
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
        if total.is_exhausted() || !self.connection.ingress().is_blocked() {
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
            if drained.is_exhausted() && self.connection.ingress().is_blocked() {
                return Ok(total);
            }
            if drained.is_exhausted() || !drained.has_drained() {
                return Err(error.into());
            }
        }
    }
}

pub enum Event<'d, C: server::Connection<'d> + ?Sized, Selected> {
    Head {
        message: C::Message,
        head: sark_http::field::metadata::section::state::RetainedHead<C::Fields, C::Selection>,
    },
    Data {
        selected: Selected,
        data: C::Data,
        boundary: sark_core::manifold::stream::Boundary,
    },
    Trailers {
        selected: Selected,
        head: sark_http::field::metadata::section::state::RetainedHead<C::Fields, C::Selection, ()>,
        boundary: sark_core::manifold::stream::Boundary,
    },
    Reset {
        selected: Selected,
    },
}

pub trait Calls {
    type Entry;

    fn entry(self, key: crate::stream::Key) -> Option<Self::Entry>;
}

impl Calls for () {
    type Entry = core::convert::Infallible;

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
            Option<Event<'d, Connection<'d, Self::App, Self::Evidence, Self::Router>, S::Entry>>,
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
    ) -> Result<ControlFlow<(), Option<Event<'d, Connection<'d, A, E, R>, S::Entry>>>, conn::Error>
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
        use sark_core::manifold::server::Connection as _;
        self.connection.poll_wake()
    }
}
