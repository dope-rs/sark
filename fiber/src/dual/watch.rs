use crate::dual::{Key, Pair};
use crate::run;
use dope::{
    core::{
        driver::{self, result::SubmitCause, schedule::ready::wake::Address, settings::Resource},
        executor::{self, root},
        io::datagram::ReceiveError,
    },
    manifold::network::{
        self, Wait,
        datagram::RejectCause,
        listener::{AcceptError, Watch},
    },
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
    http::payload::compress::dynamic::hash,
    life::{
        mode::Disabled,
        session::{
            self,
            report::{Event, On, Sink},
        },
    },
    manifold::deadline::config,
};
use sark_h3::manifold::server::{
    Handler, Tasks,
    failure::{self, Packet},
    run::Application,
    startup,
};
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

impl From<RejectCause> for Stop {
    fn from(cause: RejectCause) -> Self {
        Self::Quic(cause)
    }
}

type Udp<'d> = network::Signal<'d, RejectCause>;
type Waits<'a, 'd> = Pair<Wait<'a, 'd, AcceptError>, Wait<'a, 'd, RejectCause>>;

#[derive(Default)]
pub struct Signal<'d>(Udp<'d>);

pub struct Target<'a, 'd>(&'a Udp<'d>);

impl<'d> Pair<Watch<'d>, Signal<'d>> {
    pub fn split(&mut self) -> (Pair<&Watch<'d>, Target<'_, 'd>>, Waits<'_, 'd>) {
        let (tcp, accept) = self.tcp.split();
        let (udp, packet) = self.udp.0.split();
        (
            Pair {
                tcp,
                udp: Target(udp),
            },
            Pair {
                tcp: accept,
                udp: packet,
            },
        )
    }

    pub fn error(&self) -> Option<Stop> {
        match (self.tcp.error(), self.udp.0.error()) {
            (Some(tcp), Some(udp)) => Some(Stop::Both(tcp, udp)),
            (Some(tcp), None) => Some(Stop::Tcp(tcp)),
            (None, Some(udp)) => Some(Stop::Quic(udp)),
            (None, None) => None,
        }
    }
}

impl<'d> root::Root<'d> for Waits<'_, 'd> {
    type Output = Stop;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Stop> {
        let (wait, target, _, _) = context.into_parts();
        let wait = wait.get_mut();
        let wake = Address::from(target);
        match wait.tcp.poll(wake) {
            Poll::Ready(tcp) => Poll::Ready(Stop::Tcp(tcp)),
            Poll::Pending => wait.udp.poll(wake).map(Stop::Quic),
        }
    }
}

impl<'a, 'd> Target<'a, 'd> {
    pub fn bind<'g: 'd, const ID: u8, L: routing::LocalRoute + 'a, A>(
        self,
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
            Disabled(On(Log(run::Log(errors), self.0))),
            lifetime,
            deadline,
            hash::Seed::new(driver.driver_ref().random_seed()),
        );
        Ok(Endpoint::new(socket, handler, Run::new(Tasks::new())))
    }
}

struct Log<'a, 'd>(run::Log<'a>, &'a Udp<'d>);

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
                self.1.record(RejectCause::Submit(error));
            }
            failure::Endpoint::Rejected(error) => self.1.record(error),
            _ => self.0.write(format_args!("h3: {event:?}")),
        }
    }
}
