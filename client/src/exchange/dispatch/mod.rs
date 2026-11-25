//! One linear connection-admission and request-submission transition.

use dope::core::driver::schedule::clock::Check;
mod admit;
mod backend;
mod prepared;

use std::{ops::ControlFlow, task};

pub(crate) use admit::Admit;
pub(crate) use backend::Backend;
use dope::core::driver::schedule::ready::wake::queue;
use dope_fiber::{
    abi,
    context,
    task::time::budget,
};
pub(crate) use prepared::Prepared;
use crate::Error;

use crate::exchange::request::{Admitted, Headers};

enum State<'scope, 'request, 'app, 'd: 'app, R, D, L: 'app> {
    Prepare {
        request: &'scope Admitted<'request>,
        headers: Headers<'request>,
    },
    Wait {
        prepared: Prepared<R>,
        registration: queue::Registration<'app, 'd, L>,
    },
    Dial(D),
}

#[must_use = "a request is not dispatched unless this fiber is polled"]
pub(crate) struct Dispatch<'scope, 'request, 'app, 'd, B: Backend<'app, 'd>> {
    backend: B,
    check: Check<'d, budget::Elapsed>,
    state: Option<State<'scope, 'request, 'app, 'd, B::Route, B::Connecting, B::Lanes>>,
}

impl<'app, 'd, B: Backend<'app, 'd>> Drop for Dispatch<'_, '_, 'app, 'd, B> {
    fn drop(&mut self) {
        if let Some(State::Wait {
            mut registration, ..
        }) = self.state.take()
        {
            self.backend.cancel(&mut registration);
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

impl<'app, 'd, B: Backend<'app, 'd>> abi::Fiber<'d> for Dispatch<'_, '_, 'app, 'd, B> {
    type Output = Result<B::Stream, Error<B::Cause, B::Mailbox>>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, mut admit) = call.into_admit();
        let this = this.get_mut();
        let backend = this.backend;
        let check = this.check;
        let Some(mut state) = this.state.take() else {
            return task::Poll::Pending;
        };
        loop {
            state = match state {
                State::Prepare { request, headers } => {
                    match backend.prepare(request, headers) {
                        Ok(prepared) => State::Wait {
                            prepared,
                            registration: queue::Registration::new(),
                        },
                        Err(error) => {
                            return task::Poll::Ready(Err(error));
                        }
                    }
                }
                State::Wait {
                    prepared,
                    registration: mut reg,
                } => match backend.admit(prepared, check, admit.context().driver()) {
                    Ok(Admit::Stream(stream)) => {
                        return task::Poll::Ready(Ok(stream));
                    }
                    Ok(Admit::Dial(connecting)) => State::Dial(connecting),
                    Ok(Admit::Wait(prepared)) => {
                        if let Err(error) = backend.try_register(
                            prepared.route(),
                            &mut reg,
                            admit.context().as_ref(),
                        ) {
                            backend.cancel(&mut reg);
                            return task::Poll::Ready(Err(Error::Capacity(error)));
                        }
                        this.state = Some(State::Wait {
                            prepared,
                            registration: reg,
                        });
                        return task::Poll::Pending;
                    }
                    Err(error) => {
                        backend.cancel(&mut reg);
                        return task::Poll::Ready(Err(error));
                    }
                },
                State::Dial(connecting) => {
                    return match backend.connect(connecting, check, admit) {
                        ControlFlow::Break(result) => task::Poll::Ready(result),
                        ControlFlow::Continue(connecting) => {
                            this.state = Some(State::Dial(connecting));
                            task::Poll::Pending
                        }
                    };
                }
            };
        }

    }
}
