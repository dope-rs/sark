use std::{convert::Infallible, mem::MaybeUninit, num::NonZero, task};

use crate::{Error, Failure, Safety, capacity, protocol::response, timeout};
use dope::core::driver::schedule::clock::Check;
use dope::core::executor::task::{
    Fiber,
    context::{Context, PollCall},
    time::budget,
};
use dope::{
    core::client,
    core::driver::route::Identity,
    manifold::client::{
        close, conn,
        port::{self, Slot, error::Write},
    },
};
use dope_fiber::reply::{self, recv, usage::Usage};
use o3::{buffer::pool, mem::slot};

use crate::{
    config::report,
    exchange::{
        net,
        request::{Encoded, Kind},
        response::phases,
    },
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
    reply: Option<
        reply::raw::Receiver<
            &'app reply::raw::Arena<
                'd,
                net::Outcome<'d, <F as report::raw::Policy<E>>::Stored>,
                Usage,
                net::Outcome<'d, <F as report::raw::Policy<E>>::Stored>,
                Kind,
            >,
        >,
    >,
    io: &'app port::Port<'d, pool::Cursor, ID>,
    state: client::Bound<'app, 'd, B, NonZero<u8>>,
}

impl<'app, 'd: 'app, B: ?Sized, ID: Identity> Stream<'app, 'd, B, ID> {
    pub(crate) fn submit<'turn, const CLOSE: bool, Tag, E: 'app, F>(
        io: &'app port::Port<'d, pool::Cursor, ID>,
        bound: client::Bound<'app, 'd, B>,
        mut claim: net::Claim<'app, 'turn, 'd, ID, Tag, E, F>,
        req: Encoded,
        check: Check<'d, budget::Elapsed>,
    ) -> Result<Stream<'app, 'd, B, ID, E, F>, Error<F::Detail<'app>>>
    where
        Tag: net::PoolTag<'d, ID>,
        F: report::raw::Policy<E>,
    {
        match Self::try_submit(io, bound, &mut claim, req, check) {
            Ok(stream) => {
                claim.commit();
                Ok(stream)
            }
            Err(error) => {
                if CLOSE || matches!(error, Error::NotConnected) {
                    claim.retire();
                } else {
                    claim.release();
                }
                Err(error)
            }
        }
    }

    fn try_submit<'turn, Tag, E: 'app, F>(
        io: &'app port::Port<'d, pool::Cursor, ID>,
        bound: client::Bound<'app, 'd, B>,
        claim: &mut net::Claim<'app, 'turn, 'd, ID, Tag, E, F>,
        req: Encoded,
        check: Check<'d, budget::Elapsed>,
    ) -> Result<Stream<'app, 'd, B, ID, E, F>, Error<F::Detail<'app>>>
    where
        Tag: net::PoolTag<'d, ID>,
        F: report::raw::Policy<E>,
    {
        let conn = claim.connection();
        let lane = claim.lane();
        let (wire, kind) = req.into_parts();
        let mut storage = MaybeUninit::uninit();
        let item = match Slot::try_new(
            io,
            claim.region(),
            conn,
            wire,
            (),
            slot::raw::Vacant::new(&mut storage),
        ) {
            Ok(item) => item,
            Err(rejected) => {
                let (wire, cause) = rejected.into_parts();
                drop(wire);
                return Err(match cause {
                    Write::Unknown | Write::Inactive => Error::NotConnected,
                    Write::Rejected(cause) => {
                        Error::Capacity(capacity::Error::RequestEgress(cause))
                    }
                });
            }
        };
        let mut item = match item {
            Ok(item) => item,
            Err(wire) => {
                drop(wire);
                return Err(Error::NotConnected);
            }
        };
        check
            .check()
            .map_err(|elapsed| Error::Timeout(timeout::Phase::Dispatch.expire(elapsed)))?;
        let reply = reply::raw::Receiver::try_new(
            lane,
            item.get_mut().token(),
            [recv::Accepted::Payload],
            kind,
        )
        .map_err(Error::Reply)?;
        let stream = Stream {
            conn,
            reply: Some(reply),
            io,
            state: bound.bind(NonZero::<u8>::MIN),
        };
        Slot::publish(item);
        Ok(stream)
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

impl<'app, 'd: 'app, B: ?Sized, ID: Identity, E: 'app, F: report::raw::Policy<E>> phases::Events<'d>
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
