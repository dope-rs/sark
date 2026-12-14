use crate::common::Yield;
use core::array;
use std::{cell::Cell, fmt, rc::Rc, task::Poll};

use dope_fiber::task::PollFn;

use dope_test::harness::observe::VecCellExt as _;
use o3::buffer::{
    resident,
    storage::{self, Shared},
};
use sark::core::http::payload::response::{
    dispatch::{
        Stream,
        chunk::{self, Chunk},
    },
    headers::Application,
};
use sark_core::life::{self, audit};
use sark_core::{
    http::field::{self, Value},
    literal,
};
use sark_fiber::fiber::{IntoStream, IterStream};

use crate::common::{
    chunks::{Chunks, Counted, Trace},
    support::Reply,
};

#[sark_fiber::request]
pub struct EchoReq {
    #[header("x-echo", default = "none")]
    pub echo: Shared,
    #[raw_body]
    pub payload: Shared,
}

#[sark_fiber::handler]
pub(crate) fn greeting()
-> Stream<IterStream<array::IntoIter<Chunk<'d>, 2>>, [field::Entry<'d, Application>; 1]> {
    [Chunk::from(b"hello"), Chunk::from(b" world")]
        .into_stream()
        .headers([field::Entry::new(
            sark_fiber::header_name!("content-type"),
            literal!(Value::try_bytes(b"text/plain")),
        )])
}

#[sark_fiber::handler]
pub(crate) fn absent() -> Stream<IterStream<array::IntoIter<Chunk<'d>, 0>>> {
    Stream::new(None)
}

#[sark_fiber::handler]
pub(crate) fn array_handler() -> Stream<IterStream<array::IntoIter<Chunk<'d>, 2>>> {
    [Chunk::from(b"hello "), Chunk::from(b"world!")].into_stream()
}

#[sark_fiber::handler]
pub(crate) async fn empty() -> Stream<IterStream<array::IntoIter<Chunk<'d>, 0>>> {
    Yield::new().await;
    [].into_stream()
}

#[sark_fiber::handler]
pub(crate) fn echo_handler<#[body] B: AsRef<[u8]>, F>(
    request: EchoReq,
    state: &State<F>,
) -> Output<'req, 'd>
where
    F: for<'r, 's> Fn(Result<Output<'r, 's>, Error<'s>>) -> Output<'r, 's>,
{
    (state.0)((|| {
        let chunk = Chunk::try_new(Shared::<resident::State<'_>>::from(
            Shared::try_copy(request.payload.as_ref()).map_err(Error::Copy)?,
        ))
        .map_err(Error::Empty)?;
        Ok([chunk].into_stream().headers([field::Entry::new(
            sark_fiber::header_name!("x-echo"),
            Value::try_bytes(request.echo).map_err(Error::Header)?,
        )]))
    })())
}

type Output<'req, 'd> =
    Stream<IterStream<array::IntoIter<Chunk<'d>, 1>>, [field::Entry<'req, Application>; 1]>;

pub struct State<F>(pub F)
where
    F: for<'r, 's> Fn(Result<Output<'r, 's>, Error<'s>>) -> Output<'r, 's>;

#[derive(Debug)]
pub enum Error<'d> {
    Copy(storage::AllocError),
    Empty(chunk::Empty<'d>),
    Header(field::Error),
}

sark_fiber::define_route! {
    pub StreamDispatch<F>: State<F>
    where F: for<'r, 's> Fn(Result<Output<'r, 's>, Error<'s>>) -> Output<'r, 's>
    => {
        GET "/stream" => stream(capacity = 32) greeting,
        GET "/arrays" => stream(capacity = 32) array_handler,
        GET "/absent" => stream(capacity = 1) absent,
        POST "/echo" => request(header) stream(capacity = 32) echo_handler,
    }
}

#[sark_fiber::handler]
pub(crate) fn pending() -> Stream<Chunks<Chunk<'d>>, [field::Entry<'d, Application>; 1]> {
    Stream::new(Some(
        Chunks::new(
            [
                Chunk::from(b"alpha"),
                Chunk::from(b"-beta"),
                Chunk::from(b"-gamma"),
            ],
            None,
        )
        .end_on_last(true),
    ))
    .headers([field::Entry::new(
        sark_fiber::header_name!("content-type"),
        literal!(Value::try_bytes(b"text/plain")),
    )])
}

#[sark_fiber::request]
pub struct Extent {
    #[query("n", default = "0")]
    n: u64,
}

#[sark_fiber::handler]
pub(crate) fn counted(request: Extent) -> Stream<Counted<'d>, (), true> {
    Counted::reply(request.n)
}

sark_fiber::define_route! {
    pub HeadOnly: () => {
        HEAD "/" => request(query) stream(capacity = 1) counted,
    }
}

#[sark_fiber::handler]
pub(crate) async fn counted_later(request: Extent) -> Stream<Counted<'d>, (), true> {
    Yield::new().await;
    Counted::reply(request.n)
}

sark_fiber::define_route! {
    pub StreamPendingDispatch: () => {
        GET "/pipeline" => crate::common::route::baseline::Full,
        GET "/stream" => stream(capacity = 32) pending,
        GET "/count" => request(query) stream(capacity = 1) counted,
        HEAD "/count" => request(query) stream(capacity = 1) counted,
        GET "/later-count" => request(query) async stream(capacity = global, body = discarded) counted_later,
    }
}

pub struct Failure<'a> {
    pub cause: &'a str,
    pub trace: Rc<Trace>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    Ready,
    Committed,
    Terminal(life::Outcome),
    Retired,
}

pub struct Observer<'a> {
    pub events: &'a Cell<Vec<Event>>,
    pub snapshots: &'a Cell<Vec<audit::Snapshot>>,
    pub diagnostics: &'a Cell<Option<String>>,
}

impl<C: Copy, S: Copy> life::Observer<C, S> for Observer<'_> {
    fn observe(&mut self, event: life::Event<C, S>) {
        self.events.push(match event {
            life::Event::TaskPollReady(_) => Event::Ready,
            life::Event::ResponseCommitted { .. } => Event::Committed,
            life::Event::Terminal { outcome, .. } => Event::Terminal(outcome),
            life::Event::ExchangeRetired(_) => Event::Retired,
            _ => return,
        });
    }

    fn diagnostic<E: fmt::Debug>(&mut self, cause: &E) {
        assert!(
            self.diagnostics
                .replace(Some(format!("{cause:?}")))
                .is_none()
        );
    }

    fn audit(&mut self, _: C, snapshot: audit::Snapshot) {
        self.snapshots.push(snapshot);
    }
}

impl Failure<'_> {
    fn stream<'a, 'd>(&self, cause: &'a str) -> Stream<Chunks<Result<Chunk<'d>, &'a str>>> {
        Stream::new(Some(Chunks::new(
            [Ok(Chunk::from(b"before-error")), Err(cause)],
            Some(Rc::clone(&self.trace)),
        )))
    }
}

#[sark_fiber::handler]
pub(crate) fn failing<'a>(state: &Failure<'a>) -> Stream<Chunks<Result<Chunk<'d>, &'a str>>> {
    state.stream("read-failed")
}

#[sark_fiber::handler]
pub(crate) async fn later<'a>(state: &Failure<'a>) -> Stream<Chunks<Result<Chunk<'d>, &'a str>>> {
    Yield::new().await;
    PollFn::new(|context| {
        while let Some(_permit) = context.work().permit() {}
        Poll::Ready(())
    })
    .await;
    state.stream(state.cause)
}

#[sark_fiber::handler]
pub(crate) fn next() -> Reply {
    Reply::ok(b"next".to_vec())
}

sark_fiber::define_route! {
    pub StreamFailureDispatch<'a>: Failure<'a> => {
        GET "/direct" => stream(capacity = 1) failing,
        HEAD "/direct" => stream(capacity = 1) failing,
        GET "/later" => async stream(capacity = global, body = discarded) later,
        HEAD "/later" => async stream(capacity = global, body = discarded) later,
        GET "/next" => next,
    }
}
