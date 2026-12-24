use crate::{head, reply};
use dope::timer;
use dope_manifold::{io, keep};
use std::ops;

pub(super) mod again;
pub(super) mod around;
pub(super) mod gone;
pub(super) mod host;
pub(super) mod page;
pub(super) mod seat;
pub(super) mod shape;
pub(super) mod spare;
pub(super) mod visit;
pub(super) mod wait;

pub trait App<'d>: Sized {
    type Host;
    type Work: keep::Keep<'d, crate::Host<Self::Host>>;
    type Held;
    type Around: crate::Around<'d, Self>;

    const PATHS: &'static head::Paths = &head::Paths::NONE;

    fn route<V: crate::Visit<'d, Self>>(
        verb: crate::Verb,
        path: head::Found<'_>,
        visit: V,
    ) -> V::Out;

    fn whole<V: crate::Again<'d, Self>>(held: Self::Held, visit: V) -> V::Out;

    fn is_out(_: &mut Self::Host, _: &mut Self::Work) -> bool {
        false
    }

    fn poll<'p, I: io::Io<'d, Peer = ()>, P: reply::Plan>(
        _: &mut Self::Host,
        _: &mut Self::Work,
        _: &mut I,
        _: reply::Pen<'p, P>,
    ) -> ops::ControlFlow<Option<timer::Due>, reply::Sent> {
        ops::ControlFlow::Break(None)
    }

    fn flow<'p, I: io::Io<'d, Peer = ()>, P: reply::Plan>(
        _: &mut Self::Host,
        _: &mut Self::Work,
        _: &mut I,
        _: reply::Pen<'p, P>,
    ) -> ops::ControlFlow<crate::Pause, reply::Sent> {
        use dope_manifold::io::Step;
        ops::ControlFlow::Break(crate::Pause {
            step: Step::Close,
            due: timer::Due::NONE,
        })
    }
}
