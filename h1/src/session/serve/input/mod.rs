use crate::{
    session::{self, serve},
    wire::{self, body::Payload, parsing::Rejection, read::Storage},
};
use core::{ops::ControlFlow, task::Poll};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use o3::{
    base::{cell::region, num},
    buffer::{View, storage},
    mem::slot,
};
use sark_core::request;
use sark_core::{
    body::{self, admit, credit, flow},
    life::{self, sequence},
    request::BindError,
    route::{self, field::query},
};

pub(super) mod buffers;
pub(super) mod paths;

pub struct Input;

impl<'d, Q: route::Schema> serve::Buffering<'d, Q> for Input {
    type Codec = Q::Body;
    type Fields = serve::HeadData<Q, storage::Shared>;
    type Id = ();
    type Account = ();
    type Parts = <Q::Body as flow::Buffer<'d>>::Parts;

    fn initialize<'s, 'i, const BUILD: bool, B: admit::Extent, E: credit::Evidence>(
        output: slot::Vacant<'s, serve::Open<'d, Q, Self, B>, region::Identity<'i>>,
        partial: serve::Partial<'_, 'd, Self::Codec, B>,
        head: serve::HeadData<Q, storage::Shared>,
        (): (),
        event: E,
    ) -> serve::StartResult<'s, 'i, 'd, Q, Self, B> {
        buffers::start::<Q, Self, _, _>(output, partial, head, (), event)
    }
}

type Charged<'d, H, C, P, B = usize> =
    slot::Product<(), request::Id<'d>, H, super::Body<'d, C, P, super::Credit<'d, C>, B>>;
type Building<'d, K, H, C, B, F> = serve::Product<
    K,
    Charged<'d, H, C, admit::Open, B>,
    (serve::Pages<'d, C>, (credit::Single, F)),
>;
type Reading<'d, K, I, H, C, B, F> =
    serve::Product<K, serve::Plain<'d, I, H, C, admit::Open, B>, (serve::Pages<'d, C>, ((), F))>;

impl Input {
    pub(super) fn rejected<'d, T, E: flow::Failure>(error: flow::PushError<T, E>) -> Rejection<'d> {
        match error {
            flow::PushError::Body(error) => Rejection::Close(wire::Failure::task_body(error)),
            flow::PushError::Codec(rejected) => Rejection::Decode(rejected.discard().reject()),
        }
    }

    pub(super) fn build<
        'd,
        const BUILD: bool,
        C: flow::Codec<'d>,
        B: admit::Extent,
        O: credit::Domain,
    >(
        loan: credit::Loan<&mut serve::Body<'d, C, admit::Open, serve::Credit<'d, C>, B>, O>,
        ledger: &mut credit::Ledger<'_, O>,
        event: &mut impl credit::Evidence,
    ) -> Result<bool, Rejection<'d>> {
        if !BUILD {
            return Ok(false);
        }
        match flow::Codec::poll_open(loan, ledger, event, body::DEFAULT_BUILD_STEP_BUDGET) {
            Poll::Pending => Ok(true),
            Poll::Ready(Ok(())) => Ok(false),
            Poll::Ready(Err(error)) => Err(Rejection::Decode(flow::Failure::reject(&error))),
        }
    }

    pub fn cancel<'d, K: Copy, I: Copy, H, C: flow::Buffer<'d>, B: admit::Extent, F>(
        input: slot::Occupied<'_, Reading<'d, K, I, H, C, B, F>>,
        life: &mut impl sequence::Mode<K>,
    ) {
        let exchange = input.prefix;
        let (_, request, tail) = input.split();
        serve::discard(request, &mut life.body(exchange));
        exchange.retire(life, life::Outcome::Cancelled);
        drop(tail);
    }

    pub fn cancel_open<'d, K: Copy, H, C: flow::Codec<'d>, B: admit::Extent, F>(
        input: slot::Occupied<'_, Building<'d, K, H, C, B, F>>,
        life: &mut impl sequence::Mode<K>,
    ) {
        let exchange = input.prefix;
        let (_, request, tail) = input.split();
        abandon_task(request, life.body(exchange));
        exchange.retire(life, life::Outcome::Cancelled);
        drop(tail);
    }

    pub fn cancel_task<'d, K: Copy, H, C: flow::Codec<'d>>(
        input: slot::Occupied<'_, serve::Product<K, Charged<'d, H, C, admit::Finished>>>,
        life: &mut impl sequence::Mode<K>,
    ) {
        let exchange = input.prefix;
        let (_, request, _) = input.split();
        abandon_task(request, life.body(exchange));
        exchange.retire(life, life::Outcome::Cancelled);
    }

    pub fn cancel_buf<'d, K: Copy, H, C: flow::Codec<'d>>(
        input: slot::Occupied<
            '_,
            serve::Product<K, serve::Plain<'d, request::Id<'d>, H, C, admit::Finished>>,
        >,
        life: &mut impl sequence::Mode<K>,
    ) {
        let exchange = input.prefix;
        drop(input);
        exchange.retire(life, life::Outcome::Cancelled);
    }

    pub fn work<'turn, 'step, 'a, 'w, 'd, D, W, L, Next, ID, B, Frame, H, C, S, T>(
        mut selected: serve::Selected<'_, Next::Value, S, T>,
        input: &mut crate::Cursor<'_, '_>,
        scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
        native: session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
    ) -> session::Step<'turn, 'd, session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>>
    where
        'd: 'a + 'w,
        W: Spec + 'd,
        D: session::Dispatch<'d, ID, W, L>,
        ID: Identity,
        B: admit::Extent,
        C: flow::Codec<'d>,
        S: slot::Shape,
        T: num::raw::Word,
        Next: slot::Path<S, Value = Building<'d, conn::Id<'d, ID>, H, C, B, Frame>>,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    {
        let serve::RequestScope { turn, life } = scope;
        let slot = selected.get_mut();
        let exchange = slot.prefix;
        let mut event = life.body(exchange);
        let outcome = credit::Single::borrow(&mut slot.head, |loan, mut ledger| {
            Self::build::<true, _, _, _>(loan, &mut ledger, &mut event)
        });
        let pending = match outcome {
            Ok(true) => {
                drop(event);
                true
            }
            Ok(false) => {
                drop(event);
                selected.retag::<Next>();
                if !input.as_ref().is_empty() {
                    return session::Step::Continue(session::Next(native, turn.writer.checkpoint));
                }
                false
            }
            Err(reason) => {
                let (_, request, tail) = selected.withdraw().split();
                abandon_task(request, event);
                let reason = session::reject::<_, _, true>(life, exchange, reason);
                drop(tail);
                turn.writer.output.reason = Some(reason);
                false
            }
        };
        native.idle(turn, pending, input, life, None)
    }
}

pub(super) fn abandon_task<'d, H, C: flow::Codec<'d>, P: admit::Phase, B: admit::Extent>(
    request: slot::Occupied<'_, Charged<'d, H, C, P, B>>,
    mut event: impl credit::Evidence,
) {
    let (_, fields, body) = request.split();
    let amount = body::Release::amount(&*body);
    drop(body);
    drop(fields);
    amount.released(&mut event, credit::Disposition::Discarded);
}

type Buffered<'d, C> =
    serve::Body<'d, serve::BodyBuffer<'d, C>, admit::Buffered, serve::Parts<'d, C>>;
type Prepared<'d, R, H, C> = Result<ControlFlow<R, (H, Buffered<'d, C>)>, Rejection<'d>>;

pub(super) fn buffer_task<
    'input,
    'cursor: 'input,
    'fresh: 'input,
    'ranges,
    'pages,
    'd,
    R,
    Line,
    B,
    O,
>(
    head: &serve::RequestHead<'_, &O, R>,
    id: request::Id<'d>,
    complete: super::Received<'ranges, 'pages, 'd, R::Codec>,
    scan: serve::Scan<'d, R::Codec>,
    track: admit::Track<admit::Finished, impl admit::Extent>,
) -> Prepared<'d, R::Ready, R::Fields, R::Codec>
where
    R: route::Own<'d>,
    B: query::Plan<0, Request = R>,
    O: serve::ReadHead<'input, 'cursor, 'fresh, B, R::Head>,
    R::Head: Storage<R, Line>,
{
    let (consumed, received) = complete;
    let head_len = head.end.wire_len();
    let input = head.origin.input();
    let len = track.len();
    if matches!(
        received,
        Payload::Empty | Payload::Inline(..) | Payload::Chunked(_) | Payload::Discarded(_)
    ) && (len == 0 || track.retention() == admit::Retention::Discarded)
        && let Some(ready) = R::empty_task()
    {
        head.origin
            .borrowed(head_len, head.layout, head.params, head.fields.raw)?;
        return Ok(ControlFlow::Break(ready));
    }
    let (head, body) = 'buffer: {
        let (head, source) = 'source: {
            let (owner, source) = match (received, track.retention()) {
                (Payload::Inline(..), admit::Retention::Retained) => {
                    <R::Head as Storage<R, Line>>::retain_pair(
                        input,
                        head_len.get() as usize,
                        consumed,
                    )?
                }
                (Payload::Chunked(chunks), admit::Retention::Retained) => {
                    let hold = input.try_prefix(consumed).map_err(wire::Failure::Input)?;
                    let ranges = chunks
                        .into_ranges()
                        .try_set(View::new(&hold))
                        .map_err(|error| wire::Failure::Chunk(error.into()))?;
                    let source = ranges.try_retain().map_err(wire::Failure::View)?;
                    let owner = <R::Head as Storage<R, Line>>::shared(&hold, head_len)?;
                    (owner, source)
                }
                (Payload::Streamed(pages, _), _) => {
                    let head = head.retained::<R, B>()?;
                    let body = match flow::Ingress::<'d, serve::BodyBuffer<'d, R::Codec>>::into_body(
                        pages, track, scan,
                    ) {
                        Ok(body) => body,
                        Err(rejected) => {
                            let (pages, error) = rejected.into_parts();
                            drop(head);
                            drop(pages);
                            return Err(Rejection::Failed(wire::Failure::Bind(BindError::Body(
                                error,
                            ))));
                        }
                    };
                    break 'buffer (head, body);
                }
                (
                    Payload::Empty
                    | Payload::Inline(..)
                    | Payload::Chunked(_)
                    | Payload::Discarded(_),
                    _,
                ) => {
                    let head = head.retained::<R, B>()?;
                    break 'source (head, None);
                }
            };
            let head = <R::Head as Storage<R, Line>>::owned(
                owner,
                head.layout,
                head.params,
                head.fields.raw,
            )?;
            (head, source)
        };
        let body = match source {
            Some(source) => track
                .try_body::<serve::BodyBuffer<'d, R::Codec>, (), ()>(source)
                .map_err(|rejected| rejected.discard()),
            None => track
                .try_empty::<serve::BodyBuffer<'d, R::Codec>, (), ()>(scan)
                .map_err(|rejected| rejected.discard()),
        }
        .map_err(|error| wire::Failure::Bind(BindError::Body(error)))?;
        (head, body)
    };
    let fields = R::fields(head, id)
        .map_err(|error| Rejection::Close(wire::Failure::Route(R::reject(error)).reason()))?;
    Ok(ControlFlow::Continue((fields, body)))
}
