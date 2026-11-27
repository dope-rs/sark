//! HTTP/3 application-budget adapter for generated tasks.
use std::{mem, pin};

use app::step;
use dope::core::driver;
use dope_quic::{
    conn::id,
    runtime::{
        mux,
        mux::{handler, handler::net},
    },
    stream,
    wire::stream::Id,
};
use driver::schedule::{app, ready};
use mux::app::{Driver, Selected as _, Set, Turn};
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

impl<'d, R, O, L, E, Q, const ID: u8, B> Driver<'d, server::Handler<'d, R, O, L, E, Q>, ID, B>
    for Tasks
where
    R: server::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + endpoint::Mode<id::Domain<id::Driver<'d>, ID>, net::Owner<id::Driver<'d>, ID>>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    L: rotation::Policy<'d>,
    E: deadline::Policy<'d>,
    E::State: State<'d>,
    B: stream::Retain<'d>,
    server::Handler<'d, R, O, L, E, Q>: handler::Handler<
            'd,
            ID,
            B,
            id::Driver<'d>,
            Connection = server::Session<'d, R, ID, L, E::State, O::Retention>,
        >,
{
    fn has_work(&self, task: pin::Pin<&server::Handler<'d, R, O, L, E, Q>>) -> bool {
        R::has_work(task.project_ref().router, owner::Scope::Any)
    }

    fn drive<'scope, 'turn, C>(
        &mut self,
        turn: Turn<'scope, server::Handler<'d, R, O, L, E, Q>, C>,
        parent: ready::Target<'d>,
        work: app::Work<'turn, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> quota::Admission<step::Flow>
    where
        C: Set<'d, server::Handler<'d, R, O, L, E, Q>, ID, B, id::Driver<'d>>,
    {
        let (mut task, conns) = turn.into_parts();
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
                let Some(permit) = work.permit() else {
                    parent.wake();
                    return quota::Admission::Exhausted;
                };
                let receipt = step::Receipt::direct(permit);
                let Some(mut selected) = conns.next() else {
                    return quota::Admission::Empty;
                };
                let local = {
                    let Some(mut slot) = selected.app() else {
                        return quota::Admission::Empty;
                    };
                    let local = {
                        let (handle, state, conn) = slot.split();
                        let this = task.as_mut().project();
                        turn::drive(
                            Item::new(
                                state,
                                this.router,
                                this.observer,
                                conn,
                                handle,
                                driver.driver_ref().clock().now(),
                            ),
                            this.lifetime,
                            parent,
                        );
                        conn.application().sync(state.deadline());
                        state.has_work()
                    };
                    slot.set_ready(local);
                    local
                };
                selected.finish();
                let tasks = R::has_work(task.as_ref().project_ref().router, owner::Scope::Any);
                let flow = match local || tasks {
                    true => step::Flow::Batch,
                    false => step::Flow::Yield,
                };
                receipt.settle(flow)
            }
            Work::Task => {
                let this = task.as_mut().project();
                match R::drive_tasks::<O, L, E, Q, B, C>(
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
