use std::task;

use dope::core::driver::schedule::{clock::Check, ready::wake::queue};
use dope_fiber::task::{Fiber, context::PollCall, time::budget};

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
    Wait(Option<((R, Encoded), queue::Registration<'app, 'd, L>)>),
    Dial(D),
}

#[must_use = "a request is not dispatched unless this fiber is polled"]
pub(crate) struct Dispatch<'scope, 'request, 'app, 'd, B: Backend<'app, 'd>> {
    backend: B,
    check: Check<'d, budget::Elapsed>,
    state: State<'scope, 'request, 'app, 'd, B::Route, B::Connecting, B::Lanes>,
}

impl<'app, 'd, B: Backend<'app, 'd>> Drop for Dispatch<'_, '_, 'app, 'd, B> {
    fn drop(&mut self) {
        match &mut self.state {
            State::Wait(Some((_, wait))) => self.backend.cancel(wait),
            State::Dial(dial) => self.backend.cancel_dial(dial),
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
            state: State::Prepare { request, headers },
        })
    }
}

impl<'app, 'd, B: Backend<'app, 'd>> Fiber<'d> for Dispatch<'_, '_, 'app, 'd, B> {
    type Output = Result<B::Stream, Error<B::Cause, B::Mailbox>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (fiber, context) = call.into_parts();
        let this = fiber.get_mut();
        let backend = this.backend;
        let check = this.check;
        let state = &mut this.state;
        loop {
            let (prepared, mut reg) = match state {
                State::Prepare { request, headers } => {
                    let (request, headers) = (*request, *headers);
                    *state = State::Wait(None);
                    (
                        backend.prepare(request, headers, context.driver().region_token())?,
                        queue::Registration::new(),
                    )
                }
                State::Wait(slot) => match slot.take() {
                    Some(fields) => fields,
                    None => return task::Poll::Pending,
                },
                State::Dial(dial) => return backend.poll_dial(dial, check, context),
            };
            match backend.admit(prepared, check, context.driver()) {
                Ok(Admit::Stream(stream)) => return task::Poll::Ready(Ok(stream)),
                Ok(Admit::Dial(dial)) => *state = State::Dial(dial),
                Ok(Admit::Wait(prepared)) => {
                    if let Err(error) = backend.try_register(&prepared.0, &mut reg, context) {
                        backend.cancel(&mut reg);
                        return task::Poll::Ready(Err(Error::Capacity(error)));
                    }
                    *state = State::Wait(Some((prepared, reg)));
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
