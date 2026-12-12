use std::{pin::Pin, ptr, task};

use dope::core::{
    driver::schedule::{clock::Check, ready::wake::queue},
    executor::task::{Fiber, context::PollCall, time::budget},
};

use crate::{
    Error,
    exchange::{
        backend::{Admit, Backend},
        request::{Admitted, Encoded, Headers},
    },
};

pub(super) mod stream;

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
    pub(crate) fn timed<'timer>(
        backend: B,
        request: &'scope Admitted<'request>,
        headers: Headers<'request>,
        scope: &'timer mut budget::Scope<'_, 'd>,
    ) -> budget::Timeout<'timer, 'd, Self>
    where
        Self: 'timer,
    {
        scope.timeout(Self {
            backend,
            check: scope.checkpoint(),
            state: Some(State::Prepare { request, headers }),
        })
    }
}

impl<'app, 'd, B: Backend<'app, 'd>> Fiber<'d> for Dispatch<'_, '_, 'app, 'd, B> {
    type Output = Result<B::Stream, Error<B::Cause, B::Mailbox>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (fiber, mut admit) = call.into_admit();
        let this = fiber.get_mut();
        let backend = this.backend;
        let check = this.check;
        let state = &mut this.state;
        loop {
            let (prepared, mut reg) = match state {
                None => return task::Poll::Pending,
                Some(State::Prepare { request, headers }) => {
                    let (request, headers) = (*request, *headers);
                    *state = None;
                    (
                        backend.prepare(request, headers)?,
                        queue::Registration::new(),
                    )
                }
                Some(State::Wait { prepared, wait }) => {
                    // SAFETY: admission consumes precisely these fields before polling can resume.
                    unsafe {
                        let fields = (ptr::read(prepared), ptr::read(wait));
                        ptr::write(state, None);
                        fields
                    }
                }
                Some(State::Dial(dial, encoded)) => {
                    // SAFETY: Pending retains this final child; Ready drops
                    // it below before its output is consumed.
                    let (poll, context) = unsafe { admit.invoke(Pin::new(&mut *dial)) };
                    let task::Poll::Ready(outcome) = poll else {
                        return task::Poll::Pending;
                    };
                    // SAFETY: end this variant's child, move Encoded once,
                    // and clear the parent after both field loans end.
                    let encoded = unsafe {
                        ptr::drop_in_place(dial);
                        let encoded = ptr::read(encoded);
                        ptr::write(state, None);
                        encoded
                    };
                    return task::Poll::Ready(backend.connect(outcome, encoded, check, context));
                }
            };
            match backend.admit(prepared, check, admit.context().driver()) {
                Ok(Admit::Stream(stream)) => return task::Poll::Ready(Ok(stream)),
                Ok(Admit::Dial(dial, encoded)) => {
                    *state = Some(State::Dial(dial, encoded));
                }
                Ok(Admit::Wait(prepared)) => {
                    if let Err(error) = backend.try_register(&prepared.0, &mut reg, admit.context())
                    {
                        backend.cancel(&mut reg);
                        return task::Poll::Ready(Err(Error::Capacity(error)));
                    }
                    *state = Some(State::Wait {
                        prepared,
                        wait: reg,
                    });
                    return task::Poll::Pending;
                }
                Err(error) => {
                    backend.cancel(&mut reg);
                    return task::Poll::Ready(Err(error));
                }
            }
        }
    }
}
