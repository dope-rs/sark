use dope::{
    core::{
        driver::{
            route::{Identity, KeyTag},
            schedule::ready::wake::Address,
            settings::{Resource, claim, errors},
        },
        executor::root,
    },
    manifold::network::listener,
};
use o3::base::cell::region;
use std::task::Poll;
use watch::{Signal, Stop, Wait};

pub mod launch;
pub mod tls;
pub mod watch;

type Key<'d, const ID: u8> = region::Seed<'d, <KeyTag<ID> as Identity>::Path>;

#[pin_project::pin_project]
#[derive(Default, dope::Application)]
#[repr(C)]
pub struct Pair<T, U> {
    #[pin]
    #[app]
    pub tcp: T,
    #[pin]
    #[app]
    pub udp: U,
}

impl<T: Resource, U: Resource> Resource for Pair<T, U> {
    type Domains = <(T, U) as Resource>::Domains;

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        (&self.tcp, &self.udp).include_in(needs)
    }
}

impl<'d> Pair<listener::Watch<'d>, Signal<'d>> {
    pub fn split(
        &mut self,
    ) -> (
        Pair<&listener::Watch<'d>, &Signal<'d>>,
        Pair<listener::Wait<'_, 'd>, Wait<'_, 'd>>,
    ) {
        let (tcp, accept) = self.tcp.split();
        let (udp, packet) = self.udp.split();
        (
            Pair { tcp, udp },
            Pair {
                tcp: accept,
                udp: packet,
            },
        )
    }

    pub fn error(&self) -> Option<Stop> {
        match (self.tcp.error(), self.udp.error()) {
            (Some(tcp), Some(udp)) => Some(Stop::Both(tcp, udp)),
            (Some(tcp), None) => Some(Stop::Tcp(tcp)),
            (None, Some(udp)) => Some(Stop::Quic(udp)),
            (None, None) => None,
        }
    }
}

impl<'d> root::Root<'d> for Pair<listener::Wait<'_, 'd>, Wait<'_, 'd>> {
    type Output = Stop;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Stop> {
        let (wait, target, _, _) = context.into_parts();
        let wait = wait.get_mut();
        let wake = Address::from(target);
        match wait.tcp.poll(wake) {
            Poll::Ready(tcp) => Poll::Ready(Stop::Tcp(tcp)),
            Poll::Pending => wait.udp.poll(wake),
        }
    }
}
