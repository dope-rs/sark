//! One linear connection-admission and request-submission transition.

use dope::core::driver::schedule::{clock::Check, ready::wake::queue};
use dope::core::executor::task::time::budget;

use crate::exchange::request::{Admitted, Encoded, Headers};

mod backend;
mod sealed;

pub(crate) use backend::Backend;

pub(crate) enum Admit<S, D, R> {
    Stream(S),
    Dial(D, Encoded),
    Wait((R, Encoded)),
}

enum State<'scope, 'request, 'app, 'd: 'app, R, D, L: 'app> {
    Prepare {
        request: &'scope Admitted<'request>,
        headers: Headers<'request>,
    },
    Wait {
        prepared: (R, Encoded),
        wait: queue::Registration<'app, 'd, L>,
    },
    Dial(D, Encoded),
}

#[must_use = "a request is not dispatched unless this fiber is polled"]
pub(crate) struct Dispatch<'scope, 'request, 'app, 'd, B: Backend<'app, 'd>> {
    backend: B,
    check: Check<'d, budget::Elapsed>,
    state: Option<State<'scope, 'request, 'app, 'd, B::Route, B::Connecting, B::Lanes>>,
}

impl<'app, 'd, B: Backend<'app, 'd>> Drop for Dispatch<'_, '_, 'app, 'd, B> {
    fn drop(&mut self) {
        match self.state.take() {
            Some(State::Wait { mut wait, .. }) => {
                self.backend.cancel(&mut wait);
            }
            Some(State::Dial(dial, ..)) => self.backend.cancel_dial(dial),
            _ => {}
        }
    }
}

impl<'scope, 'request, 'app, 'd, B: Backend<'app, 'd>> Dispatch<'scope, 'request, 'app, 'd, B> {
    pub(crate) const fn new(
        backend: B,
        request: &'scope Admitted<'request>,
        headers: Headers<'request>,
        check: Check<'d, budget::Elapsed>,
    ) -> Self {
        Self {
            backend,
            check,
            state: Some(State::Prepare { request, headers }),
        }
    }
}
