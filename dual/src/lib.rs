use dope::core::driver::{
    route::{Identity, KeyTag},
    settings::{Resource, claim, errors},
};
use o3::base::cell::region;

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
