//! HTTP/3 application-budget adapter for generated tasks.
use std::{mem, pin};

use app::step;
use dope::core::driver;
use dope_quic::{
    conn::id,
    runtime::{mux, mux::auth},
    stream,
};
use driver::schedule::{app, ready};
use mux::{app::Driver, router::Set};
use o3::{depot::arena::slab::key, mem::quota};
use ready::node::owner;
use task::ingress::item::Item;

use crate::manifold::{
    requests, server,
    server::{Session, rotation, run, task},
};
use sark_core::deadline::control;

#[derive(Clone, Copy, Eq, PartialEq, dope::WorkGraph)]
#[repr(u8)]
enum Work {
    Build,
    Task,
}

/// QUIC endpoint policy for generated Sark tasks.
pub struct Tasks {
    work: WorkGraph,
}

impl Tasks {
    pub fn new() -> Self {
        Self {
            work: WorkGraph::new(),
        }
    }
}

impl Default for Tasks {
    fn default() -> Self {
        Self::new()
    }
}

impl<'d, R, O, L, E, const ID: u8, B> Driver<'d, server::Handler<'d, R, O, L, E>, ID, B> for Tasks
where
    R: run::Application<'d, ID>,
    O: server::Mode<'d, ID>,
    L: rotation::Policy<'d>,
    E: control::Policy<'d, key::Handle<requests::Tag>>,
    B: stream::Retain<'d>,
{
    fn has_work(&self, task: pin::Pin<&server::Handler<'d, R, O, L, E>>) -> bool {
        R::has_work(task.project_ref().router, owner::Scope::Any)
    }

    fn drive<'scope, 'turn, A>(
        &mut self,
        mut task: pin::Pin<&'scope mut server::Handler<'d, R, O, L, E>>,
        conns: Set<'scope, 'd, A, Session<'d, R, ID, L, E::State, O::Retention>, ID, B>,
        parent: ready::Target<'d>,
        work: app::Work<'turn, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> quota::Admission<step::Flow>
    where
        A: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
    {
        let build = conns.has_ready();
        let source = match self.work.find(|source| match source {
            Work::Build => build,
            Work::Task => R::has_work(task.as_ref().project_ref().router, owner::Scope::Any),
        }) {
            Some(source) => source,
            None => return quota::Admission::Empty,
        };
        let flow = match source {
            Work::Build => {
                let Some(_) = work.permit() else {
                    parent.wake();
                    return quota::Admission::Exhausted;
                };
                let Some(local) = conns.run_next(|handle, state, mut conn| {
                    let this = task.as_mut().project();
                    Item::<super::Lane<'d, R, O, E, B, ID>, L, ID>::new(
                        state,
                        this.router,
                        this.observer,
                        &mut conn,
                        handle,
                        driver.driver_ref().clock().now(),
                    )
                    .drive(this.lifetime, parent);
                    conn.set_deadline(state.deadline());
                    let local = state.has_work();
                    conn.set_ready(local);
                    local
                }) else {
                    return quota::Admission::Empty;
                };
                if local || R::has_work(task.as_ref().project_ref().router, owner::Scope::Any) {
                    step::Flow::Batch
                } else {
                    step::Flow::Yield
                }
            }
            Work::Task => {
                let this = task.as_mut().project();
                match R::drive_tasks::<super::Lane<'d, R, O, E, B, ID>, L, A>(
                    this.router,
                    conns,
                    this.observer,
                    build.then_some(parent),
                    work,
                    driver,
                ) {
                    quota::Admission::Empty => return quota::Admission::Empty,
                    quota::Admission::Exhausted => return quota::Admission::Exhausted,
                    quota::Admission::Item(flow) => flow,
                }
            }
        };
        self.work.account(source);
        quota::Admission::Item(flow)
    }
}

const _: () = assert!(mem::size_of::<Tasks>() == 1);
