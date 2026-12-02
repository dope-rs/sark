use std::{convert::Infallible, ops::ControlFlow};

use o3::alloc;
use sark_core::{
    life::mode::Disabled,
    manifold::{
        schedule,
        server::{drain, timing},
        stream::{Boundary, Message as _},
    },
};

use crate::{
    conn::{config, event},
    server::{
        self, app,
        runtime::{Connection, Drain, Event, Read},
        task::{Requests, SyncCases},
    },
};

#[doc(hidden)]
pub struct Route<R> {
    router: R,
    limits: server::Config,
}

impl<R> Route<R> {
    pub(in crate::server) const fn new(router: R, limits: server::Config) -> Self {
        Self { router, limits }
    }
}

impl<'d, R: SyncCases<'d>> app::Spec<'d, ()> for Route<R> {
    type Failure = Infallible;
    type Fields = R::Plan;
    type Egress = R::Egress;
    type State = Requests<'d, R, 7>;
    type Timing = timing::Off;
    type Build = alloc::Error;

    fn layout(&self) -> app::Layout {
        app::Layout::new(
            config::DEFAULT_STREAM_CAPACITY,
            self.limits.max_connection_body_bytes,
        )
    }

    fn state(&self, capacity: app::Capacity) -> Result<Self::State, Self::Build> {
        Requests::try_new(capacity.streams())
    }

    fn accepts(_: &<Self::Fields as sark_http::field::metadata::section::Policy>::Block) -> bool {
        true
    }

    fn drive<'a, 'work, E, O, H, P>(
        &mut self,
        state: &mut Self::State,
        read: &mut Read<'a, 'work, 'd, Self, E, O, H, P, ()>,
    ) -> Result<drain::Progress, app::Error<Self::Failure>>
    where
        E: event::Evidence,
        O: Copy,
        P: app::Diagnostic<Self::Failure, O>,
        Read<'a, 'work, 'd, Self, E, O, H, P, ()>: Drain<'d, App = Self, Router = (), Evidence = E>,
    {
        let owner = read.turn.owner();
        let work = read.turn.work();
        let mut bindings = &self.router;
        let mode = &mut Disabled;
        let egress = std::mem::replace(&mut read.egress, schedule::Egress::Unchanged);
        if matches!(egress, schedule::Egress::Released) {
            state.flow_wakes(read.connection);
            state.released();
            if read.connection.ingress().has_event() || read.connection.ingress().is_blocked() {
                state.pump::<_, _, _, _, _, _, true>(
                    read.connection,
                    owner,
                    &mut bindings,
                    self.limits,
                    work,
                    mode,
                    read.report,
                );
            } else {
                state.pump::<_, _, _, _, _, _, false>(
                    read.connection,
                    owner,
                    &mut bindings,
                    self.limits,
                    work,
                    mode,
                    read.report,
                );
            }
        }
        let mut events = drain::Events::new(work);
        loop {
            let event = match read
                .next(&mut events, &mut state.requests)
                .map_err(app::Error::Connection)?
            {
                ControlFlow::Break(()) => break,
                ControlFlow::Continue(None) => continue,
                ControlFlow::Continue(Some(event)) => event,
            };
            match event {
                Event::Head { message, head } => {
                    let result = self
                        .router
                        .begin(
                            head,
                            state,
                            read.connection,
                            message.key(),
                            message.boundary(),
                            owner,
                            work,
                            self.limits,
                            read.report,
                        )
                        .map_err(app::Error::Connection)?;
                    if let ControlFlow::Break(code) = result {
                        read.connection.streams().cancel(message.key(), code);
                    }
                }
                Event::Data {
                    selected,
                    data,
                    boundary,
                } => {
                    let control = Requests::<R, 7>::receive(
                        selected.into_inner(),
                        &mut state.body_credit,
                        read.connection,
                        [data],
                        boundary,
                        owner,
                        &mut bindings,
                        self.limits,
                        mode,
                        read.report,
                    );
                    state.requests.account(control);
                }
                Event::Trailers {
                    selected,
                    head,
                    boundary,
                } => {
                    if matches!(boundary, Boundary::End) {
                        let control = Requests::<R, 7>::receive(
                            selected.into_inner(),
                            &mut state.body_credit,
                            read.connection,
                            [],
                            Boundary::End,
                            owner,
                            &mut bindings,
                            self.limits,
                            mode,
                            read.report,
                        );
                        state.requests.account(control);
                    }
                    drop(head);
                }
                Event::Reset { selected } => {
                    let key = selected.key();
                    if let Err(error) = unsafe {
                        Requests::<R, 7>::close_selected(
                            selected.into_inner(),
                            &mut state.body_credit,
                            read.connection,
                        )
                    } {
                        read.connection.streams().cancel(key, error.code());
                    }
                }
            }
        }
        let progress = events.finish();
        state.flow_wakes(read.connection);
        state.pump::<_, _, _, _, _, _, true>(
            read.connection,
            owner,
            &mut bindings,
            self.limits,
            work,
            mode,
            read.report,
        );
        if read.connection.ingress().is_blocked() && state.has_ready() {
            state.flow_wakes(read.connection);
            state.pump::<_, _, _, _, _, _, false>(
                read.connection,
                owner,
                &mut bindings,
                self.limits,
                work,
                mode,
                read.report,
            );
        }
        if !read.connection.ingress().has_event() {
            state.flow_wakes(read.connection);
            state.pump::<_, _, _, _, _, _, false>(
                read.connection,
                owner,
                &mut bindings,
                self.limits,
                work,
                mode,
                read.report,
            );
        }
        if read.connection.ingress().has_event() || state.has_ready() {
            read.turn.wake().wake();
        }
        Ok(progress)
    }

    fn close<E: event::Evidence, O: Copy>(
        &mut self,
        state: &mut Self::State,
        carrier: &mut Connection<'d, Self, E, ()>,
        _: O,
    ) {
        state.clear_sync(carrier);
    }

    fn wake(state: &mut Self::State, wake: schedule::Wake<crate::stream::Key>) -> bool {
        state.wake(wake)
    }

    fn released(state: &mut Self::State) {
        state.released();
    }

    fn activity(state: &Self::State) -> schedule::Quiescence {
        if state.is_empty() {
            schedule::Quiescence::Quiet
        } else {
            schedule::Quiescence::Busy
        }
    }
}
