use std::pin::Pin;

use dope::core::driver::{self, route::{Identity, KeyTag}};
use dope::manifold::network::listener::handler::failures;
use dope::manifold::network::wire;
use dope_fiber::{abi, task::storage::{scope::{Brand, Owned, Scope}, set}};
use sark_h2::{conn::config as h2_config, server, server::runtime::app::App};
use crate::server::{
    runtime::{direct, run, state::active, stream, unary},
    service::{handler::Handler, task},
};

mod bank;
#[doc(hidden)]
pub mod call;
pub mod calls;
pub mod config;
pub(in crate::server) mod egress;
#[doc(hidden)]
pub mod mode;
#[doc(hidden)]
pub mod runtime;
pub mod service;

pub use bank::Bank;
pub(in crate::server) use bank::lease::Lease;

/// A service recipe paired with its gRPC limits and server mode.
#[must_use = "a gRPC plan must be built by a protocol host"]
pub struct Plan<'a, F, M, R = failures::Close> {
    recipe: F,
    bank: &'a Bank,
    mode: M,
    report: R,
}

impl<'a, F, M> Plan<'a, F, M> {
    pub const fn new(recipe: F, bank: &'a Bank, mode: M) -> Self {
        Self {
            recipe,
            bank,
            mode,
            report: failures::Close,
        }
    }

    pub fn report<R>(self, report: R) -> Plan<'a, F, M, R> {
        Plan {
            recipe: self.recipe,
            bank: self.bank,
            mode: self.mode,
            report,
        }
    }
}

impl<'a, H: Handler, F> Plan<'a, H, mode::Direct, F> {
    pub fn build<'d, W: wire::Spec + 'd, ID: Identity>(
        self,
        protocol: server::Plan,
    ) -> Result<App<'d, ID, run::Service<'a, direct::Policy<H, active::Entry<'a>>>, W, F>, h2_config::Error> {
        let app = self.mode.build(self.recipe, self.bank);
        App::new(app, protocol, self.report)
    }
}

impl<F, M> Plan<'_, F, mode::Demand<M>> {
    pub fn try_tasks<'s, 'd, D, T, A: abi::Fiber<'d>>(
        &self,
        brand: Brand<'s>,
        binding: driver::Binding<'d>,
    ) -> Result<Owned<'s, set::Tasks<'d, A, T, D>>, mode::Error> {
        let capacity = self.mode.capacity();
        set::Tasks::try_owned(brand, capacity, binding.owners())
            .map_err(|cause| mode::Error::Task { requested: capacity, cause })
    }
}

impl<'a, 'life, H: task::unary::Handler + 'life>
    Plan<'a, &'life H, mode::Demand<mode::UnaryTag>>
{
    pub fn build<'brand, 's, 'd: 'life>(
        self,
        tasks: Scope<'brand, Pin<&'s mut set::Tasks<
            'd, H::Task<'life, 'd>, active::Entry<'a>, unary::Domain,
        >>>,
        protocol: server::Plan,
    ) -> Result<App<'d, KeyTag<0>, run::Service<'a, unary::Policy<'brand, 's, 'a, 'life, 'd, H>>>, h2_config::Error> {
        let policy = unary::Policy::new(self.recipe, tasks);
        App::new(run::Service::new(policy, self.bank), protocol, self.report)
    }
}

impl<'a, 'life, H: task::stream::Handler + 'life>
    Plan<'a, &'life H, mode::Demand<mode::StreamTag>>
{
    pub fn build<'brand, 's, 'd: 'life>(
        self,
        tasks: Scope<'brand, Pin<&'s mut set::Tasks<
            'd,
            task::stream::Fiber<'d, H::Task<'life, 'd>, H::Request<'d>, H::Response, H::Codec>,
            active::Entry<'a>,
            stream::Domain,
        >>>,
        protocol: server::Plan,
    ) -> Result<App<'d, KeyTag<0>, run::Service<'a, stream::Policy<'brand, 's, 'a, 'life, 'd, H>>>, h2_config::Error> {
        let policy = stream::Policy::new(self.recipe, tasks);
        App::new(run::Service::new(policy, self.bank), protocol, self.report)
    }
}
