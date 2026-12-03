//! One linear connection-admission and request-submission transition.

use dope::core::driver::schedule::clock::Check;
mod admit;
mod backend;

pub(crate) use admit::Admit;
pub(crate) use backend::Backend;
use dope::core::driver::schedule::ready::wake::queue;
use dope::core::executor::task::time::budget;

use crate::exchange::request::{Admitted, Encoded, Headers};

enum State<'scope, 'request, 'app, 'd: 'app, R, D, L: 'app> {
    Prepare {
        request: &'scope Admitted<'request>,
        headers: Headers<'request>,
    },
    Wait {
        prepared: (R, Encoded),
        registration: queue::Registration<'app, 'd, L>,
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
            Some(State::Wait {
                mut registration, ..
            }) => {
                self.backend.cancel(&mut registration);
            }
            Some(State::Dial(connecting, encoded)) => {
                self.backend.cancel_connecting(connecting);
                drop(encoded);
            }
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

mod raw {
    use std::{pin::Pin, ptr, task};

    use dope::core::executor::task::{
        Fiber,
        context::{self, PollCall},
    };

    use crate::Error;

    use super::{Admit, Backend, Dispatch, State, queue};

    impl<'app, 'd, B: Backend<'app, 'd>> Fiber<'d> for Dispatch<'_, '_, 'app, 'd, B> {
        type Output = Result<B::Stream, Error<B::Cause, B::Mailbox>>;

        fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
            let (this, mut admit) = call.into_admit();
            let this = this.get_mut();
            let backend = this.backend;
            let check = this.check;
            let state = &mut this.state;
            loop {
                match state {
                    None => return task::Poll::Pending,
                    Some(State::Prepare { request, headers }) => {
                        let (request, headers) = (*request, *headers);
                        *state = None;
                        match backend.prepare(request, headers) {
                            Ok(prepared) => {
                                *state = Some(State::Wait {
                                    prepared,
                                    registration: queue::Registration::new(),
                                });
                            }
                            Err(error) => return task::Poll::Ready(Err(error)),
                        }
                    }
                    Some(State::Wait {
                        prepared,
                        registration,
                    }) => {
                        // SAFETY: move exactly this variant's fields, then end
                        // their old drop ownership before invoking admission.
                        let (prepared, mut reg) = unsafe {
                            let fields = (ptr::read(prepared), ptr::read(registration));
                            ptr::write(state, None);
                            fields
                        };
                        match backend.admit(prepared, check, admit.context().driver()) {
                            Ok(Admit::Stream(stream)) => return task::Poll::Ready(Ok(stream)),
                            Ok(Admit::Dial(connecting, encoded)) => {
                                *state = Some(State::Dial(connecting, encoded));
                            }
                            Ok(Admit::Wait(prepared)) => {
                                if let Err(error) =
                                    backend.try_register(&prepared.0, &mut reg, admit.context())
                                {
                                    backend.cancel(&mut reg);
                                    return task::Poll::Ready(Err(Error::Capacity(error)));
                                }
                                *state = Some(State::Wait {
                                    prepared,
                                    registration: reg,
                                });
                                return task::Poll::Pending;
                            }
                            Err(error) => {
                                backend.cancel(&mut reg);
                                return task::Poll::Ready(Err(error));
                            }
                        }
                    }
                    Some(State::Dial(connecting, encoded)) => {
                        // SAFETY: Pending retains this final child; Ready drops
                        // it below before its output is consumed.
                        let (poll, context) =
                            unsafe { context::raw::poll(Pin::new(&mut *connecting), admit) };
                        let task::Poll::Ready(outcome) = poll else {
                            return task::Poll::Pending;
                        };
                        // SAFETY: end this variant's child, move Encoded once,
                        // and clear the parent after both field loans end.
                        let encoded = unsafe {
                            ptr::drop_in_place(connecting);
                            let encoded = ptr::read(encoded);
                            ptr::write(state, None);
                            encoded
                        };
                        return task::Poll::Ready(
                            backend.connect(outcome, encoded, check, context),
                        );
                    }
                }
            }
        }
    }
}
