use core::ops::ControlFlow;

use o3::buffer::{resident, segments};
use sark_core::{body::{Policy, receive::raw::Receive}, decode::state};

use crate::server::{payload::Buffer, state::exchange::{Accepted, Data, Input, Rejected}};

fn resolve_body<'d, T, S>(
    outcome: ControlFlow<T, S>,
    body: Buffer<'d>,
) -> ControlFlow<(T, Rejected), (S, Buffer<'d>)> {
    match outcome {
        ControlFlow::Continue(slot) => ControlFlow::Continue((slot, body)),
        ControlFlow::Break(stop) => ControlFlow::Break((stop, Rejected::Body(body.inner.into_release()))),
    }
}

fn resolve_sync<'d, P: Policy, T, S>(outcome: ControlFlow<T, S>, body: P::Receiving<'d, Data<'d>>) -> ControlFlow<(T, Rejected), (S, P::Receiving<'d, Data<'d>>)> {
    match outcome {
        ControlFlow::Continue(slot) => ControlFlow::Continue((slot, body)),
        ControlFlow::Break(stop) => ControlFlow::Break((stop, Rejected::Body(<P::Receiving<'d, Data<'d>> as Receive<'d, Data<'d>>>::into_release(body)))),
    }
}

impl<'d, F: Input<'d> + state::admit::Bodies> state::admit::Resolve<F> for Accepted<'d> {
    type Stopped<T> = (T, Rejected);

    fn sync_open<P: Policy, T, S>(outcome: ControlFlow<T, S>, body: F::SyncOpen<P>) -> ControlFlow<Self::Stopped<T>, (S, P::Receiving<'d, Data<'d>>)> {
        resolve_sync::<P, T, S>(outcome, F::sync_open::<P>(body))
    }
    fn sync_done<P: Policy, T, S>(outcome: ControlFlow<T, S>, body: F::SyncFinished<P>) -> ControlFlow<Self::Stopped<T>, (S, P::Receiving<'d, Data<'d>>)> {
        resolve_sync::<P, T, S>(outcome, F::sync_done::<P>(body))
    }

    fn open<T, S>(
        outcome: ControlFlow<T, S>,
        body: F::TaskOpen,
    ) -> ControlFlow<Self::Stopped<T>, (S, Buffer<'d>)> {
        resolve_body(outcome, body.into())
    }

    fn finished<T, S>(
        outcome: ControlFlow<T, S>,
        body: F::TaskFinished,
    ) -> ControlFlow<Self::Stopped<T>, (S, Buffer<'d>)> {
        resolve_body(outcome, body.into())
    }

    fn duplex<T, S>(
        outcome: ControlFlow<T, S>,
        body: F::DuplexOpen,
    ) -> ControlFlow<Self::Stopped<T>, (S, Option<segments::Chain<resident::Shared<'d>>>)> {
        match outcome {
            ControlFlow::Continue(slot) => ControlFlow::Continue((slot, F::duplex(body))),
            ControlFlow::Break(stop) => {
                drop(body);
                ControlFlow::Break((stop, Rejected::Duplex))
            }
        }
    }
}

