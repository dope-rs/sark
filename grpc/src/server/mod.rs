use std::pin::Pin;

use dope::core::driver::{self, route::KeyTag};
use dope::manifold::network::{listener::handler::failures, wire};
use dope_fiber::{abi, task::storage::{scope::{Brand, Owned, Scope}, set}};
use sark_h2::{conn::config as h2_config, server, server::runtime::app::App};
use crate::server::{
    runtime::{run, stream, unary},
    service::task,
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

impl<F, M, R> Plan<'_, F, mode::Demand<M>, R> {
    pub fn try_tasks<'s, 'd, D, A: abi::Fiber<'d>>(
        &self,
        brand: Brand<'s>,
        binding: driver::Binding<'d>,
    ) -> Result<Owned<'s, set::Tasks<'d, A, D>>, mode::Error> {
        let capacity = self.mode.capacity();
        set::Tasks::try_owned(brand, capacity, binding.owners())
            .map_err(|cause| mode::Error::Task { requested: capacity, cause })
    }
}

impl<'a, 'life, H: task::unary::Handler + 'life, R>
    Plan<'a, &'life H, mode::Demand<mode::UnaryTag>, R>
{
    pub fn build<'brand, 's, 'd: 'life>(
        self,
        tasks: Scope<'brand, Pin<&'s mut set::Tasks<
            'd, unary::Unary<'a, H::Task<'life, 'd>>, unary::Domain,
        >>>,
        protocol: server::Plan,
    ) -> Result<App<'d, KeyTag<0>, run::Application<'a, unary::Work<'brand, 's, 'a, 'life, 'd, H>>, wire::Identity, R>, h2_config::Error> {
        App::new(run::Application::new(unary::Work::new(self.recipe, tasks), self.bank), protocol, self.report)
    }
}

impl<'a, 'life, H: task::stream::Handler + 'life, R>
    Plan<'a, &'life H, mode::Demand<mode::StreamTag>, R>
{
    pub fn build<'brand, 's, 'd: 'life>(
        self,
        tasks: Scope<'brand, Pin<&'s mut set::Tasks<
            'd,
            task::stream::Fiber<'a, 'd, H::Task<'life, 'd>, H::Request<'d>, H::Response, H::Codec>,
            stream::Domain,
        >>>,
        protocol: server::Plan,
    ) -> Result<App<'d, KeyTag<0>, run::Application<'a, stream::Work<'brand, 's, 'a, 'life, 'd, H>>, wire::Identity, R>, h2_config::Error> {
        App::new(run::Application::new(stream::Work::new(self.recipe, tasks), self.bank), protocol, self.report)
    }
}
