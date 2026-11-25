use sark_core::manifold::task::app;

use sark_core::body::{self, credit, flow};

pub(in crate::manifold) mod raw;

use crate::manifold::{
    Phase,
    requests::{
        self,
        entries::{Entry, State},
        task,
    },
};

pub(in crate::manifold) enum Failure<E> {
    Step(flow::Error<E>),
    StepRelease {
        error: flow::Error<E>,
        release: body::Error,
    },
    Admit(body::Error),
    AdmitRelease {
        error: body::Error,
        release: credit::Error,
    },
}

impl<E> Failure<E> {
    pub(super) fn admit<F: credit::Evidence, O: credit::Origin>(
        ledger: &mut credit::raw::Ledger<'_, O>,
        proof: F,
        release: credit::Release<O>,
        error: body::Error,
    ) -> Self {
        match release.try_abandon(ledger, proof) {
            Ok(()) => Self::Admit(error),
            Err(release) => Self::AdmitRelease { error, release },
        }
    }
}

#[repr(transparent)]
pub(in crate::manifold::requests) struct Live<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode> {
    pub(super) entry: State<'a, 'd, A, M>,
}

impl<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode> Live<'a, 'd, A, M> {
    pub(in crate::manifold::requests) fn id(&self) -> requests::Id {
        let slot = self.entry.get();
        requests::Id::from_entry(slot.identity, self.entry.key())
    }

    pub(in crate::manifold::requests) fn phase(&self) -> Phase {
        self.entry.get().entry.phase()
    }
}

impl<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode> Live<'a, 'd, A, M> {
    fn finish_dispatch<E>(
        self,
        result: Result<A::Task, E>,
    ) -> task::Dispatch<E> {
        let id = self.id();
        let mut selected = self.entry;
        match result {
            Ok(task) => {
                selected.get_mut().entry = Entry::Active(task::Active {
                    task,
                    pending: task::Pending::Future,
                });
                selected.idle();
                task::Dispatch::Active { key: id }
            }
            Err(error) => {
                selected.stop();
                task::Dispatch::Rejected { key: id, error }
            }
        }
    }
}
