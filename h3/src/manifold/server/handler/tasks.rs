//! HTTP/3 application-budget adapter for generated tasks.
use std::{mem, pin};

use app::step;
use dope::{core::driver, manifold::network::datagram::send};
use dope_quic::{
    conn::id,
    runtime::{
        mux,
        mux::{auth, handler},
    },
    stream,
    wire::stream::Id,
};
use driver::schedule::{app, ready};
use mux::{app::Driver, router::Set};
use o3::mem::quota;
use ready::task::owner;
use sark_core::{life, life::endpoint};
use task::ingress::{item::Item, turn};

use crate::manifold::{
    server,
    server::{deadline, deadline::state::State, failure, rotation, task},
};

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
    R: server::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + endpoint::Mode<id::Domain<id::Driver<'d>, ID>, send::Owner<'d, driver::route::KeyTag<ID>>>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    L: rotation::Policy<'d>,
    E: deadline::Policy<'d>,
    E::State: State<'d>,
    B: stream::Retain<'d>,
    server::Handler<'d, R, O, L, E>: handler::Handler<
            'd,
            ID,
            B,
            id::Driver<'d>,
            Connection = server::Session<'d, R, ID, L, E::State, O::Retention>,
        >,
{
    fn has_work(&self, task: pin::Pin<&server::Handler<'d, R, O, L, E>>) -> bool {
        R::has_work(task.project_ref().router, owner::Scope::Any)
    }

    fn drive<'scope, 'turn, A>(
        &mut self,
        mut task: pin::Pin<&'scope mut server::Handler<'d, R, O, L, E>>,
        conns: Set<'scope, 'd, A, server::Session<'d, R, ID, L, E::State, O::Retention>, ID, B>,
        parent: ready::Target<'d>,
        work: app::Work<'turn, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> quota::Admission<step::Flow>
    where
        A: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
    {
        let build = conns.has_ready();
        let tasks = R::has_work(task.as_ref().project_ref().router, owner::Scope::Any);
        let source = match self.work.find(|source| match source {
            Work::Build => build,
            Work::Task => tasks,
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
                let Some(local) = conns.next(|handle, state, mut conn| {
                    let this = task.as_mut().project();
                    turn::drive(
                        Item::new(
                            state,
                            this.router,
                            this.observer,
                            &mut conn,
                            handle,
                            driver.driver_ref().clock().now(),
                        ),
                        this.lifetime,
                        parent,
                    );
                    conn.sync_deadline(state.deadline());
                    let local = state.has_work();
                    conn.set_ready(local);
                    local
                }) else {
                    return quota::Admission::Empty;
                };
                let tasks = R::has_work(task.as_ref().project_ref().router, owner::Scope::Any);
                match local || tasks {
                    true => step::Flow::Batch,
                    false => step::Flow::Yield,
                }
            }
            Work::Task => {
                let this = task.as_mut().project();
                match R::drive_tasks::<O, L, E, B, A>(
                    this.router,
                    conns,
                    this.observer,
                    build,
                    parent,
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
