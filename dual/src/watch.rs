use crate::Key;
use dope::{
    core::{
        driver::{
            self,
            result::SubmitCause,
            schedule::ready::wake::{Address, store::Slot},
            settings::Resource,
        },
        executor::{self, root},
        io::datagram::ReceiveError,
    },
    manifold::network::{datagram::RejectCause, listener::AcceptError},
};
use dope_quic::{
    errors::{Receive, detail},
    runtime::{
        endpoint::{self, Endpoint, Run},
        receive, routing,
    },
};
use o3::base::time::Positive;
use sark_core::{
    deadline::config,
    life::{
        mode::Disabled,
        session::{
            self,
            report::{Event, On, Sink},
        },
    },
};
use sark_fiber::run;
use sark_h3::manifold::server::{
    Handler, Tasks,
    failure::{self, Packet},
    run::Application,
    startup,
};
use sark_http::payload::compress::dynamic::hash;
use std::{cell::Cell, fmt::Debug, io, net::SocketAddr, task::Poll};

type Quic<'g, const ID: u8, L> = startup::Plan<'g, ID, receive::Retained, L>;

#[derive(Clone, Copy, Debug)]
pub enum Stop {
    Tcp(AcceptError),
    Quic(RejectCause),
    Both(AcceptError, RejectCause),
}

impl From<AcceptError> for Stop {
    fn from(cause: AcceptError) -> Self {
        Self::Tcp(cause)
    }
}

pub struct Signal<'d> {
    failure: Cell<Option<RejectCause>>,
    waiter: Slot<'d>,
}

impl Default for Signal<'_> {
    fn default() -> Self {
        Self {
            failure: Cell::new(None),
            waiter: Slot::empty(),
        }
    }
}

impl<'d> Signal<'d> {
    pub fn split(&mut self) -> (&Self, Wait<'_, 'd>) {
        (self, Wait(self))
    }

    pub fn error(&self) -> Option<RejectCause> {
        self.failure.get()
    }

    fn fail(&self, cause: RejectCause) {
        if self.error().is_none() {
            self.failure.set(Some(cause));
            self.waiter.wake_once();
        }
    }

    pub fn bind<'a, 'g: 'd, const ID: u8, L: routing::LocalRoute + 'a, A>(
        &'a self,
        plan: Quic<'g, ID, L>,
        driver: &mut driver::Local<'d>,
        (seed, domains): (Key<'d, ID>, &'d mut <Quic<'g, ID, L> as Resource>::Domains),
        router: A,
        errors: &'a Cell<Option<io::Error>>,
        deadline: config::Config,
    ) -> Result<impl executor::raw::App<'d> + 'a + use<'a, 'd, 'g, ID, L, A>, endpoint::BindError>
    where
        'd: 'a,
        A: Application<'d, ID> + 'a,
    {
        let startup::Plan { endpoint, config } = plan;
        let socket = endpoint.prepare::<Handler<'_, _, _, _, _>>(driver, seed, domains)?;
        let lifetime =
            session::Config::new(Positive::from_secs::<300>(), Positive::from_secs::<10>());
        let handler = Handler::new(
            router,
            config,
            Disabled(On(Log(run::Log(errors), self))),
            lifetime,
            deadline,
            hash::Seed::new(driver.driver_ref().random_seed()),
        );
        Ok(Endpoint::new(socket, handler, Run::new(Tasks::new())))
    }
}

#[must_use]
pub struct Wait<'a, 'd>(&'a Signal<'d>);

impl<'d> Wait<'_, 'd> {
    pub(crate) fn poll(&mut self, wake: Address<'d>) -> Poll<Stop> {
        match self.0.error() {
            Some(cause) => Poll::Ready(Stop::Quic(cause)),
            None => {
                self.0.waiter.set(wake);
                Poll::Pending
            }
        }
    }
}

impl<'d> root::Root<'d> for Wait<'_, 'd> {
    type Output = Stop;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Stop> {
        let (wait, target, _, _) = context.into_parts();
        wait.get_mut().poll(Address::from(target))
    }
}

impl Drop for Wait<'_, '_> {
    fn drop(&mut self) {
        self.0.waiter.clear();
    }
}

struct Log<'a, 'd>(run::Log<'a>, &'a Signal<'d>);

impl<C: Debug, S: Debug, P: Debug> Sink<C, S, P> for Log<'_, '_> {
    fn report<A: Debug + ?Sized>(&mut self, event: Event<'_, C, S, P, A>) {
        self.0.write(format_args!("h3: {event:?}"));
    }
}

impl Packet for Log<'_, '_> {
    fn diagnostic(&mut self, from: SocketAddr, len: usize, error: &detail::Diagnostic) {
        self.0.write(format_args!(
            "h3: packet from {from}, {len} bytes: {error:?}"
        ));
    }

    fn receive(&mut self, from: SocketAddr, len: usize, error: Receive) {
        self.0.write(format_args!(
            "h3: packet from {from}, {len} bytes: {error:?}"
        ));
    }

    fn endpoint(&mut self, event: failure::Endpoint<'_>) {
        match event {
            failure::Endpoint::Receive(ReceiveError::Submit(error))
            | failure::Endpoint::Submit(error)
                if error.cause() != SubmitCause::Full =>
            {
                self.1.fail(RejectCause::Submit(error));
            }
            failure::Endpoint::Rejected(error) => self.1.fail(error),
            _ => self.0.write(format_args!("h3: {event:?}")),
        }
    }
}
