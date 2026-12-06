use std::{pin::Pin, ptr, task};

use dope::core::driver::schedule::ready::wake::queue;
use dope::core::executor::task::{Fiber, context::PollCall};

use crate::{
    Error,
    exchange::dispatch::{Admit, Backend, Dispatch, State},
};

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
