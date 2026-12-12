use std::{convert::Infallible, num::NonZero, task};

use crate::{Error, Failure, Safety, protocol::response};
use dope::core::executor::task::{
    Fiber,
    context::{Context, PollCall},
};
use dope::{
    core::client,
    core::driver::route::Identity,
    manifold::client::{close, conn, port},
};
use dope_fiber::reply;
use o3::buffer::pool;

use crate::{
    config::report,
    exchange::{Responses, net, response::phases},
};

#[must_use = "the response stream must be consumed to observe the response"]
pub struct Stream<
    'app,
    'd: 'app,
    B: ?Sized,
    ID: Identity,
    E: 'app = Infallible,
    F: report::raw::Policy<E> = report::Never,
> {
    conn: conn::Id<'d, ID>,
    reply: Option<reply::raw::Receiver<&'app Responses<'d, F::Stored>>>,
    io: &'app port::Port<'d, pool::Cursor, ID>,
    state: client::Bound<'app, 'd, B, NonZero<u8>>,
}

impl<'app, 'd, B: ?Sized, ID: Identity, E, F: report::raw::Policy<E>>
    Stream<'app, 'd, B, ID, E, F>
{
    pub(in crate::exchange) fn new(
        conn: conn::Id<'d, ID>,
        reply: reply::raw::Receiver<&'app Responses<'d, F::Stored>>,
        io: &'app port::Port<'d, pool::Cursor, ID>,
        bound: client::Bound<'app, 'd, B>,
    ) -> Self {
        Self {
            conn,
            reply: Some(reply),
            io,
            state: bound.bind(NonZero::<u8>::MIN),
        }
    }
}

impl<'app, 'd: 'app, B: ?Sized, ID: Identity, E: 'app, F: report::raw::Policy<E>> Fiber<'d>
    for &mut Stream<'app, 'd, B, ID, E, F>
{
    type Output = Option<Result<response::Event<'d>, Failure<F::Detail<'app>>>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (stream, context) = call.into_parts();
        phases::Events::poll_next(&mut **stream.get_mut(), context)
    }
}

impl<'app, 'd, B: ?Sized, ID: Identity, E: 'app, F: report::raw::Policy<E>> phases::Events<'d>
    for Stream<'app, 'd, B, ID, E, F>
{
    type Error = F::Detail<'app>;

    fn attempted(&mut self, attempt: NonZero<u8>) {
        *self.state = attempt;
    }

    fn poll_next(
        &mut self,
        cx: &mut Context<'_, 'd>,
    ) -> task::Poll<Option<Result<response::Event<'d>, Failure<Self::Error>>>> {
        let Some(reply) = self.reply.as_ref() else {
            return task::Poll::Ready(None);
        };
        let wake = cx.waker().completion();
        let outcome = match reply.poll_next(cx.region_token(), Some(wake)) {
            task::Poll::Pending => return task::Poll::Pending,
            task::Poll::Ready(Some(outcome)) => outcome,
            task::Poll::Ready(None) => {
                if let Some(reply) = self.reply.take() {
                    reply.retire();
                }
                return task::Poll::Ready(None);
            }
        };
        let cause = match outcome {
            net::Outcome::Event(event) => return task::Poll::Ready(Some(Ok(event))),
            net::Outcome::Error(error) => Error::Protocol(error),
            net::Outcome::Terminal(error) => Error::Capacity(error),
            net::Outcome::Transport(error) => {
                // SAFETY: this registration borrows its original Port for 'app.
                Error::Transport(unsafe { F::scoped(error) })
            }
        };
        task::Poll::Ready(Some(Err(
            Failure::new(cause, Safety::PossiblyCommitted).attempted(*self.state)
        )))
    }
}

impl<B: ?Sized, ID: Identity, E, F: report::raw::Policy<E>> Drop for Stream<'_, '_, B, ID, E, F> {
    fn drop(&mut self) {
        if let Some(reply) = self.reply.take() {
            use close::{Directive, LocalOrigin, Reason};
            self.io.close(
                self.conn,
                Directive::reconnect(Reason::Local(LocalOrigin::OperationCancelled)),
            );
            reply.retire();
        }
    }
}

const _: () = {
    assert!(
        size_of::<client::Bound<'static, 'static, (), NonZero<u8>>>() == size_of::<NonZero<u8>>()
    );
    assert!(
        align_of::<client::Bound<'static, 'static, (), NonZero<u8>>>() == align_of::<NonZero<u8>>()
    );
};
