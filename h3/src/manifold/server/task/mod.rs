use crate::manifold::server;
use dope::core::driver::schedule::ready::task::owner::{Owner, Scope::Any};
use dope::core::executor::task::storage::fixed;
use dope::core::executor::task::storage::fixed::schedule::queue::Error::Task;
use dope::core::executor::task::storage::fixed::schedule::ready::owned;
use dope::core::{
    driver::{
        route,
        schedule::{
            app::step::Flow,
            ready::{self, task::Error},
        },
    },
    executor::task::{
        context::wake,
        storage::{
            Scope,
            fixed::schedule::{
                self,
                queue::{self, Wake},
            },
        },
    },
};
use dope_quic::{conn::id, wire::stream};
use o3::mem::{Lease, lease};
use o3::{base::num::Epoch, depot::arena::slab::external};
use sark_core::life::exchange::Id;
use sark_core::{
    life::{self, Event},
    manifold::task::{Body, response::StreamSlot},
};
use std::{num::NonZero, pin};

pub mod ingress;
pub(super) mod receive;

pub(super) fn pending<'plane, 'd, const POLLED: bool, Q, P, O, const ID: u8>(
    selected: Lease<
        schedule::raw::Record<
            'plane,
            'd,
            Q,
            server::Handle<'d, ID>,
            owned::Dequeued<'plane, 'd, server::Handle<'d, ID>>,
            P,
        >,
        lease::Open,
    >,
    requeue: bool,
    life: &mut O,
    build: bool,
    parent: ready::Target<'d>,
) -> Flow
where
    P: schedule::raw::Variant<Q>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>,
{
    let mut entry = if requeue {
        selected.into_parts().0.enqueue()
    } else {
        selected.into_parts().0.idle()
    };
    if POLLED {
        let target = *entry.target();
        life.observe(Event::TaskPollPending(Id::new(
            target.connection(),
            target.stream(),
        )));
    }
    if build {
        parent.wake();
    }
    let active = requeue || !matches!(entry.try_wake(Any), Wake::Idle,);
    if build || active {
        Flow::Batch
    } else {
        Flow::Yield
    }
}

pub(super) fn flow<'d, const ID: u8>(
    queue: pin::Pin<&queue::Owned<'d, server::Handle<'d, ID>>>,
    build: bool,
) -> Flow {
    let active = !matches!(queue.readiness(Any), Wake::Idle,);
    if build || active {
        Flow::Batch
    } else {
        Flow::Yield
    }
}

/// The original final task storage for a response that actually supplies a Stream.
pub(super) struct Streams<'slot, 'brand, 'd, Flat, Case, const ID: u8, const N: usize> {
    pub(super) scope: Scope<
        'brand,
        pin::Pin<
            &'slot mut schedule::Pool<
                'd,
                Flat,
                route::KeyTag<ID>,
                server::Handle<'d, ID>,
                server::Handle<'d, ID>,
            >,
        >,
    >,
    pub(super) quota: [&'slot mut u32; N],
    pub(super) target: server::Handle<'d, ID>,
    pub(super) parent: wake::RootWaker<'d>,
    pub(super) tag: Case,
}

impl<'slot, 'brand, 'd, Flat, Case, S, const ID: u8, const N: usize> StreamSlot<S>
    for Streams<'slot, 'brand, 'd, Flat, Case, ID, N>
where
    Case: schedule::raw::Variant<Flat, Value = Body<Case, S>>,
{
    type Owner = Result<
        Option<(
            fixed::Id<'brand, 'd, route::KeyTag<ID>, external::Key<Epoch>>,
            schedule::raw::Record<
                'slot,
                'd,
                Flat,
                server::Handle<'d, ID>,
                schedule::raw::Attached<'slot, 'd, server::Handle<'d, ID>>,
                Case,
            >,
            [&'slot mut u32; N],
        )>,
        queue::Error<server::Handle<'d, ID>>,
    >;

    fn insert(mut self, source: Option<S>) -> Self::Owner {
        const {
            assert!(N <= 1);
        }
        let Some(source) = source else {
            return Ok(None);
        };
        if self.quota.first().is_some_and(|rest| **rest == 0) {
            drop(source);
            return Err(Task(Error::Capacity {
                requested: NonZero::<usize>::MIN,
                available: 0,
            }));
        }
        let admit = match self
            .scope
            .into_admit(Owner::from(self.target.connection()), self.parent)
        {
            Ok(admit) => admit,
            Err(error) => {
                drop(source);
                return Err(error);
            }
        };
        let (id, state) = admit.install::<Case>(
            Body {
                tag: self.tag,
                held: true,
                stream: source,
            },
            self.target,
        );
        for rest in self.quota.iter_mut() {
            **rest -= 1;
        }
        Ok(Some((id, state.idle(), self.quota)))
    }
}
