use dope::core::driver::{
    self,
    route::{Identity, KeyTag},
};
use dope::manifold::app::creation;
use dope::manifold::network::listener::handler;
use dope::manifold::network::{
    conn::{egress::exec, pool::change},
    listener,
    wire::Spec,
};
use dope::net::link::egress::data;
use dope::runtime::random::HashState;
use o3::base::cell::region;
use sark_core::life::{mode, session};
use std::mem;

use crate::server::{self, runtime::Plan};

type Preparation<'w, 'd, ID, W, B, E, K, X, M, P> = Result<
    (
        Tasks<server::Plan, M, P>,
        listener::Prepared<'w, 'd, ID, super::Network<W>, B, E, K, X>,
    ),
    creation::Error,
>;

#[must_use]
pub struct Tasks<C, M = mode::Disabled, P = ()> {
    plan: C,
    task_cap: usize,
    mode: M,
    fault: P,
}

impl<ID: Identity> Tasks<Plan<ID>> {
    pub(in crate::server) const fn new(plan: Plan<ID>, task_cap: usize) -> Self {
        Self {
            plan,
            task_cap,
            mode: mode::Disabled(()),
            fault: (),
        }
    }
}

impl<C, P> Tasks<C, mode::Disabled, P> {
    pub fn observe<O>(self, observer: O) -> Tasks<C, mode::Observed<O>, P> {
        Tasks {
            plan: self.plan,
            task_cap: self.task_cap,
            mode: mode::Observed::new(observer),
            fault: self.fault,
        }
    }
}

impl<C, M> Tasks<C, M> {
    pub fn report<P>(self, report: P) -> Tasks<C, M, P> {
        Tasks {
            plan: self.plan,
            task_cap: self.task_cap,
            mode: self.mode,
            fault: report,
        }
    }
}

impl<ID: Identity, M, P> Tasks<Plan<ID>, M, P> {
    pub fn with_age(mut self, config: session::Config) -> Self {
        self.plan = self
            .plan
            .with_life(handler::Lifetime::graceful(config.age(), config.drain()));
        self
    }

    pub fn into_install<'w, W: Spec, B>(
        self,
        wire: B,
    ) -> (Tasks<server::Plan, M, P>, super::Install<'w, ID, W, B>) {
        let (install, plan) = self.plan.into_install(wire);
        (
            Tasks {
                plan,
                task_cap: self.task_cap,
                mode: self.mode,
                fault: self.fault,
            },
            install,
        )
    }

    pub fn prepare_in<'w, 'd: 'w, W, B, E, K: Copy + 'd, X: exec::Mode>(
        self,
        wire: B,
        hash: HashState<'d>,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, ID::Path>,
    ) -> Preparation<'w, 'd, ID, W, B, E, K, X, M, P>
    where
        ID: 'd,
        W: Spec + 'd,
        B: change::Prepare<'w, 'd, ID, W>,
        E: data::raw::Payload<'d> + 'd,
    {
        let (tasks, install) = self.into_install(wire);
        Ok((tasks, install.prepare(hash, driver, seed)?))
    }
}

impl<M, P> Tasks<server::Plan, M, P> {
    pub fn into_parts(self) -> (server::Plan, usize, M, P) {
        (self.plan, self.task_cap, self.mode, self.fault)
    }
}

const _: () = {
    assert!(mem::size_of::<Tasks<Plan<KeyTag<0>>>>() == mem::size_of::<(Plan<KeyTag<0>>, usize)>());
    assert!(
        mem::align_of::<Tasks<Plan<KeyTag<0>>>>() == mem::align_of::<(Plan<KeyTag<0>>, usize)>()
    );
    assert!(
        mem::size_of::<Tasks<Plan<KeyTag<0>>, mode::Observed<()>>>()
            == mem::size_of::<(Plan<KeyTag<0>>, usize)>()
    );
};
