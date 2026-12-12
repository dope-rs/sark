use crate::server::sealed::Node;
use crate::{
    FieldPlan,
    server::{
        Connection, call, config,
        runtime::{run::Failure, state},
    },
};
use dope::{
    core::driver::{Local, route::Identity, schedule::clock},
    manifold::network::{listener::conn::Id, wire},
};
use o3::{
    alloc::{self, array},
    buffer::resident::bound,
    depot::{
        capacity::Count,
        index::{self, bitmap::Fill, set},
    },
};
use sark_core::{
    deadline::control,
    life,
    manifold::{schedule, server::drain},
};
use sark_h2::{
    conn::event,
    server::{
        app, lane,
        runtime::input,
        task::{self, response::Deadline},
    },
    stream::Key,
};
use std::{cell, convert::Infallible, marker::PhantomData, mem, num, ops, pin::Pin, ptr};

pub struct Bank<G> {
    pub(super) limits: config::Limits,
    pub(super) block: array::raw::Block<Node, num::NonZero<u32>>,
    pub(super) free: cell::Cell<Option<ptr::NonNull<Node>>>,
    route: PhantomData<fn() -> G>,
}

impl<G> Bank<G> {
    pub fn try_new(cap: num::NonZero<u32>, limits: config::Limits) -> Result<Self, alloc::Error> {
        let domain = index::Domain::from(Count::new(limits.calls.get()));
        let mut first = None;
        let mut fill = array::raw::Fill::new(array::raw::Block::try_new(cap, ())?);
        let block = loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(mut vacant) => {
                    let node = Node {
                        value: set::State::try_new(domain, [Fill::Empty; 3])?,
                        next: cell::Cell::new(first),
                    };
                    first = Some(vacant.as_mut_ptr());
                    vacant.insert(node)
                }
                ops::ControlFlow::Break(block) => break block,
            };
        };
        Ok(Self {
            limits,
            block,
            free: cell::Cell::new(first),
            route: PhantomData,
        })
    }
}

const _: () = {
    assert!(
        mem::size_of::<Bank<()>>()
            == mem::size_of::<config::Limits>() + 3 * mem::size_of::<usize>()
    );
};

impl<'bank, 'd, ID, G> app::Spec<'d, ID> for &'bank Bank<G>
where
    ID: Identity + 'd,
    G: call::raw::Application<'d>,
    for<'value> &'value <G::Producer as Iterator>::Item: crate::encode::raw::Payload,
{
    type Failure = Failure;
    type Fields = FieldPlan;
    type Egress = bound::Unbounded;
    type State = state::raw::Active<'bank, 'd, G>;
    const TIMING: bool = true;
    const FAULT: bool = true;
    const ARM_AFTER_FLUSH: bool = true;
    type Build = state::Error;
    type Evidence = event::Ignore;
    type Work = ();
    type Config = ();
    type Due = Infallible;

    fn layout(&self, _: &()) -> app::Layout {
        self.limits.layout()
    }

    fn state(&self, capacity: app::Capacity, _: &()) -> Result<Self::State, Self::Build> {
        state::raw::Active::try_new(self, capacity)
    }

    fn expire<M, S>(
        self: Pin<&mut Self>,
        _: &mut Self::State,
        _: &mut Connection<'d, event::Ignore>,
        _: Id<'d, ID>,
        mode: &mut control::Project<'_, 'd, M, S, Key>,
        _: &mut schedule::Egress,
    ) -> Deadline
    where
        M: life::Mode<Id<'d, ID>, Key>,
        S: control::State<'d, Key, Due: Into<Infallible>>,
    {
        Deadline::unpolled(mode)
    }

    fn drive<'s, 'w, 'work, W, X>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        input: input::raw::Ingress<'_, 's, 'w, 'd, Self::Fields, Self::Evidence, W, ID::Path>,
        _: &mut (),
        turn: task::raw::Turn<'_, 'work, 'd, X, ()>,
        _: &mut Local<'d>,
        egress: schedule::Egress,
    ) -> Result<drain::Progress, app::Error<Failure>>
    where
        'd: 'w,
        W: wire::Spec + 'w,
        X: lane::Plan<'d, Conn = Id<'d, ID>, Fields = FieldPlan, Evidence = event::Ignore>,
    {
        state.serve(input, turn, egress)
    }

    fn activity(state: &Self::State) -> schedule::Quiescence {
        state.activity()
    }

    fn deadline(&self, state: &Self::State) -> Option<clock::Deadline<'d>> {
        state.deadline()
    }

    fn closing<M>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        native: &mut Connection<'d, event::Ignore>,
        owner: Id<'d, ID>,
        mode: &mut M,
    ) where
        M: life::Mode<Id<'d, ID>, Key>,
    {
        state.close(native);
        mode.observe(life::Event::SessionClosing(owner));
    }
}
