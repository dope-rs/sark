use crate::{
    session::{self, Empty, output},
    switch,
    wire::{self, body::Payload, parsing::Rejection, response::Context},
};
use core::{
    mem::{align_of, size_of},
    num::NonZero,
    ops::ControlFlow,
    ptr,
    task::Poll,
};
use dope::{
    core::driver::route::Identity,
    manifold::network::{conn::egress::exec, listener::conn, wire::Spec},
    net::link::egress::data,
};
use o3::{
    buffer::{hold, resident, segments, storage},
    mem::slot,
};
use sark_core::{
    body::{self, admit, credit, flow},
    decode,
    life::{self, exchange, sequence},
    manifold::Content,
    request::BindError,
    route,
};
use sark_http::{payload::fixed, request};

mod buffer;

#[repr(C)]
pub struct Input<T, P, E, A, Request, G, F> {
    pub tag: T,
    pub response: P,
    pub exchange: E,
    pub account: A,
    pub request: Request,
    pub ingress: G,
    pub frame: F,
}

impl<Tag: Copy, K: Copy, A, H, R, I: Copy, G, F>
    Input<Tag, Context, exchange::Id<K, u64>, A, decode::raw::Buffered<(), H, R, I>, G, F>
{
    /// # Safety
    /// The initialized head and the two field owners occupy the same vacant request root.
    unsafe fn publish(
        selected: *mut Self,
        receiver: slot::Occupied<'_, R>,
        pages: slot::Occupied<'_, G>,
        response: Context,
        exchange: exchange::Id<K, u64>,
        id: I,
        account: A,
        frame: F,
        tag: Tag,
    ) {
        receiver.into_uninit();
        pages.into_uninit();
        unsafe {
            ptr::addr_of_mut!((*selected).response).write(response);
            ptr::addr_of_mut!((*selected).exchange).write(exchange);
            ptr::addr_of_mut!((*selected).request.tag).write(());
            ptr::addr_of_mut!((*selected).request.prefix).write(id);
            ptr::addr_of_mut!((*selected).account).write(account);
            ptr::addr_of_mut!((*selected).frame).write(frame);
            ptr::addr_of_mut!((*selected).tag).write(tag);
        }
    }

    /// # Safety
    /// The selected request's head and receiver have already surrendered their destruction rights.
    unsafe fn retire<L: sequence::Mode<K>>(
        selected: *mut Self,
        exchange: exchange::Id<K, u64>,
        life: &mut L,
    ) {
        exchange.retire(life, life::Outcome::Cancelled);
        unsafe {
            ptr::drop_in_place(ptr::addr_of_mut!((*selected).ingress));
            ptr::drop_in_place(ptr::addr_of_mut!((*selected).account));
            ptr::drop_in_place(ptr::addr_of_mut!((*selected).frame));
        }
    }
}

impl<'d, Tag: Copy, H, C: flow::raw::Buffer<'d>, P, B: admit::Extent, G, F, K: Copy>
    Input<
        Tag,
        Context,
        exchange::Id<K, u64>,
        (),
        decode::raw::Buffered<(), H, session::raw::Body<'d, C, P, C::Parts, B>, ()>,
        G,
        F,
    >
where
    P: admit::Phase<Storage<'d, C, (), ()> = C::Storage<(), ()>>,
{
    /// # Safety
    /// The original root owns this product and may next be read only as Empty.
    pub unsafe fn cancel<L: sequence::Mode<K>>(
        mut input: slot::Occupied<'_, Self>,
        empty: Tag,
        life: &mut L,
    ) {
        let exchange = input.exchange;
        input.get_mut().tag = empty;
        let mut storage = input.into_uninit();
        let selected = storage.get_mut().as_mut_ptr();
        unsafe {
            session::raw::discard(
                ptr::addr_of_mut!((*selected).request),
                &mut life.body(exchange),
            );
            Self::retire(selected, exchange, life);
        }
    }
}

impl<'d, Tag: Copy, H, C: flow::raw::Codec<'d>, P: admit::Phase, B: admit::Extent, G, F, K: Copy>
    Input<
        Tag,
        Context,
        exchange::Id<K, u64>,
        credit::raw::Account,
        decode::raw::Buffered<
            (),
            H,
            session::raw::Body<'d, C, P, session::raw::Credit<'d, C>, B>,
            request::Id<'d>,
        >,
        G,
        F,
    >
{
    /// # Safety
    /// The original root owns this product and may next be read only as Empty.
    pub unsafe fn cancel<L: sequence::Mode<K>>(
        mut input: slot::Occupied<'_, Self>,
        empty: Tag,
        life: &mut L,
    ) {
        let exchange = input.exchange;
        input.get_mut().tag = empty;
        let mut storage = input.into_uninit();
        let selected = storage.get_mut().as_mut_ptr();
        unsafe { &mut *ptr::addr_of_mut!((*selected).account) }.scope(|ledger| {
            let event = life.body(exchange);
            let body = unsafe { &mut *ptr::addr_of_mut!((*selected).request.body) };
            let release = unsafe { ledger.bind_mut(body).into_slot() }.release();
            unsafe { ptr::drop_in_place(ptr::addr_of_mut!((*selected).request.head)) };
            release.discard(event);
        });
        unsafe { Self::retire(selected, exchange, life) };
    }
}

impl<'d, Tag: Copy, H, P: admit::Phase, B: admit::Extent, F, K: Copy>
    Input<
        Tag,
        Context,
        exchange::Id<K, u64>,
        (),
        decode::raw::Buffered<(), H, session::raw::Body<'d, (), P, (), B>, request::Id<'d>>,
        (),
        F,
    >
{
    /// # Safety
    /// The original root owns this product and may next be read only as Empty.
    pub unsafe fn cancel<L: sequence::Mode<K>>(
        mut input: slot::Occupied<'_, Self>,
        empty: Tag,
        life: &mut L,
    ) {
        let exchange = input.exchange;
        input.get_mut().tag = empty;
        let mut storage = input.into_uninit();
        let selected = storage.get_mut().as_mut_ptr();
        let event = life.body(exchange);
        unsafe {
            ptr::drop_in_place(ptr::addr_of_mut!((*selected).request.body));
            ptr::drop_in_place(ptr::addr_of_mut!((*selected).request.head));
        }
        drop(event);
        unsafe { Self::retire(selected, exchange, life) };
    }
}

impl<'d, Tag: Copy, H, C: flow::raw::Codec<'d>, K: Copy>
    Input<
        Tag,
        Context,
        exchange::Id<K, u64>,
        (),
        decode::raw::Buffered<
            (),
            H,
            session::raw::Body<'d, C, admit::Finished, session::raw::Parts<'d, C>>,
            request::Id<'d>,
        >,
        (),
        (),
    >
{
    /// # Safety
    /// The original root owns this product and may next be read only as Empty.
    pub unsafe fn cancel_buf<L: sequence::Mode<K>>(
        mut input: slot::Occupied<'_, Self>,
        empty: Tag,
        life: &mut L,
    ) {
        let exchange = input.exchange;
        input.get_mut().tag = empty;
        drop(input);
        exchange.retire(life, life::Outcome::Cancelled);
    }
}
impl<'d, Tag: Copy, H, C: flow::raw::Codec<'d>, B: admit::Extent, Frame, ID: Identity>
    Input<
        Tag,
        Context,
        exchange::Id<conn::Id<'d, ID>, u64>,
        credit::raw::Account,
        decode::raw::Buffered<
            (),
            H,
            session::raw::Body<'d, C, admit::Open, session::raw::Credit<'d, C>, B>,
            request::Id<'d>,
        >,
        session::raw::Pages<'d, C>,
        Frame,
    >
{
    /// # Safety
    /// `selected` occupies `state` and `next_tag` identifies this input after its build step.
    pub unsafe fn work<'out, 'a, 'w, Root, Activity, Switch, W, F, M, L>(
        selected: slot::Occupied<'_, Self>,
        input: &mut crate::Cursor<'_, '_>,
        state: *mut Root,
        turn: &mut session::raw::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
        empty: Tag,
        next_tag: Tag,
        life: &mut L,
        native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, F>, L::TransportTag, M>,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, F>, L::TransportTag, M>,
    >
    where
        'd: 'a + 'w,
        W: Spec + 'w + 'd,
        F: data::raw::Payload<'d>,
        M: exec::Mode,
        Switch: switch::Engine<'d>,
        Root: session::Request,
        Activity: output::Activity,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    {
        let mut selected = selected.into_uninit();
        let selected = selected.get_mut().as_mut_ptr();
        let Input {
            tag,
            request: decode::raw::Buffered {
                head: fields, body, ..
            },
            account,
            exchange,
            ingress,
            ..
        } = unsafe { &mut *selected };
        let exchange = *exchange;
        let outcome = account.scope(|mut ledger| {
            let mut event = life.body(exchange);
            let loan = unsafe { ledger.bind_mut(&mut *body) };
            match flow::raw::Codec::poll_open(
                loan,
                &mut ledger,
                &mut event,
                body::DEFAULT_BUILD_STEP_BUDGET,
            ) {
                Poll::Pending => Ok(Poll::Pending),
                Poll::Ready(Ok(())) => {
                    *tag = next_tag;
                    Ok(Poll::Ready(()))
                }
                Poll::Ready(Err(error)) => {
                    let reason = wire::Failure::Route(C::reject(&error)).body();
                    *tag = empty;
                    let loan = unsafe { ledger.bind_mut(&mut *body).into_slot() };
                    let reason = unsafe { abandon_task(fields, loan, &mut ledger, event, reason) };
                    life.reject(exchange);
                    unsafe {
                        ptr::drop_in_place(ingress);
                    }
                    turn.receive.ranges.clear();
                    Err(reason)
                }
            }
        });

        match outcome {
            Ok(Poll::Ready(())) if !input.as_ref().is_empty() => {
                return ControlFlow::Continue(native);
            }
            Err(reason) => turn.writer.output.reason = Some(reason),
            _ => {}
        }
        ControlFlow::Break(unsafe { turn.idle(state, input, native, life, exchange.connection()) })
    }
}

/// # Safety
/// `fields` is the initialized head owned by this loan and event, and must be dropped exactly once.
pub(super) unsafe fn abandon_task<'d, C, P, B, H, O, E>(
    fields: *mut H,
    loan: credit::raw::Loan<
        slot::Occupied<'_, session::raw::Body<'d, C, P, session::raw::Credit<'d, C>, B>>,
        O,
    >,
    ledger: &mut credit::raw::Ledger<'_, O>,
    event: E,
    reason: fixed::Body<'d>,
) -> fixed::Body<'d>
where
    C: flow::raw::Codec<'d>,
    P: admit::Phase,
    B: admit::Extent,
    O: credit::Origin,
    E: credit::Evidence,
{
    let release = loan.release();
    unsafe {
        ptr::drop_in_place(fields);
    }
    match release.try_abandon(ledger, event) {
        Ok(()) => reason,
        Err(error) => wire::Failure::task_credit(error),
    }
}

/// # Safety
/// `state` is the admitted vacant root. The payload and head belong to the same input prefix.
pub(super) unsafe fn buffer_task<
    'input,
    'cursor: 'input,
    'fresh: 'input,
    'ranges,
    'pages,
    'd,
    const FRESH: bool,
    Tag: Copy,
    Root,
    R,
    Line,
    K: Copy,
>(
    state: *mut Root,
    response: Context,
    exchange: exchange::Id<K, u64>,
    empty: Tag,
    finished: Tag,
    origin: &impl session::raw::ReadHead<'input, 'cursor, 'fresh, FRESH, R, R::Head, Line>,
    head_len: NonZero<u32>,
    layout: request::Layout,
    params: R::RawParams,
    raw: R::RawHeaders,
    id: request::Id<'d>,
    start: usize,
    consumed: usize,
    track: admit::Track<admit::Finished, impl admit::Extent>,
    received: Payload<'ranges, 'pages, 'd, R::Codec>,
    scan: session::raw::Scan<'d, R::Codec>,
) -> Result<Poll<R::Ready>, Rejection<'d>>
where
    R: route::Own<'d>,
    R::Head: wire::raw::Storage<R, Line>,
{
    let input = origin.input();
    let len = received.len();
    if matches!(
        received,
        Payload::Empty | Payload::Inline(_) | Payload::Chunked(_) | Payload::Discarded(_)
    ) && (len == 0 || track.retention() == admit::Retention::Discarded)
        && let Some(ready) = R::empty_task()
    {
        unsafe { origin.borrowed(head_len, layout, params, raw) }?;
        return Ok(Poll::Ready(ready));
    }
    let (head, body) = 'buffer: {
        let (head, source) = match (received, track.retention()) {
            (Payload::Inline(_), admit::Retention::Retained) => {
                if FRESH {
                    let (owner, body) = <R::Head as wire::raw::Storage<R, Line>>::retain_pair(
                        input, start, consumed,
                    )?;
                    let head = unsafe {
                        <R::Head as wire::raw::Storage<R, Line>>::owned(owner, layout, params, raw)
                    }?;
                    (head, body)
                } else {
                    let hold = input.try_prefix(consumed).map_err(wire::Failure::Input)?;
                    let head = unsafe { origin.retained(head_len, layout, params, raw) }?;
                    (
                        head,
                        segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
                            hold,
                        )),
                    )
                }
            }
            (Payload::Chunked(chunks), admit::Retention::Retained) => {
                let hold = input.try_prefix(consumed).map_err(wire::Failure::Input)?;
                let ranges =
                    unsafe { hold::raw::Set::from_parts(&hold, chunks.into_ranges(), len) };
                let source = ranges.try_retain().map_err(wire::Failure::View)?;
                let head = if FRESH {
                    let owner = <R::Head as wire::raw::Storage<R, Line>>::shared(&hold, head_len)?;
                    unsafe {
                        <R::Head as wire::raw::Storage<R, Line>>::owned(owner, layout, params, raw)
                    }
                } else {
                    unsafe { origin.retained(head_len, layout, params, raw) }
                }?;
                (head, source)
            }
            (Payload::Streamed(pages), _) => {
                let head = unsafe { origin.retained(head_len, layout, params, raw) }?;
                let body = match unsafe {
                    flow::raw::Ingress::<'d, session::raw::BodyBuffer<'d, R::Codec>>::into_body(
                        pages, track, scan,
                    )
                } {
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
                Payload::Empty | Payload::Inline(_) | Payload::Chunked(_) | Payload::Discarded(_),
                _,
            ) => {
                let head = unsafe { origin.retained(head_len, layout, params, raw) }?;
                (head, None)
            }
        };
        let body = match source {
            Some(source) => track
                .try_body::<session::raw::BodyBuffer<'d, R::Codec>, (), ()>(source)
                .map_err(|rejected| rejected.discard()),
            None => track
                .try_empty::<session::raw::BodyBuffer<'d, R::Codec>, (), ()>(scan)
                .map_err(|rejected| rejected.discard()),
        }
        .map_err(|error| wire::Failure::Bind(BindError::Body(error)))?;
        (head, body)
    };
    let fields = R::fields(head, id)
        .map_err(|error| Rejection::Close(wire::Failure::Route(R::reject(error)).body()))?;
    const {
        assert!(size_of::<Root>() >= size_of::<session::raw::TaskBuffered<'d, Tag, R, K>>());
        assert!(align_of::<Root>() >= align_of::<session::raw::TaskBuffered<'d, Tag, R, K>>());
    }
    let selected = state.cast::<session::raw::TaskBuffered<'d, Tag, R, K>>();
    let output: slot::raw::Vacant<
        '_,
        session::raw::TaskRequest<'d, R, session::raw::Parts<'d, R::Codec>>,
    > = unsafe { slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).request).cast()) };
    let request = decode::raw::Buffered::buffered(output, fields, id, body, ())
        .map_err(|error| Rejection::Close(wire::Failure::Route(error).body()))?;
    request.into_uninit();
    unsafe {
        ptr::addr_of_mut!((*selected).response).write(response);
        ptr::addr_of_mut!((*selected).exchange).write(exchange);
        ptr::addr_of_mut!((*selected).account).write(());
        ptr::addr_of_mut!((*selected).ingress).write(());
        ptr::addr_of_mut!((*selected).frame).write(());
        ptr::addr_of_mut!((*selected).tag).write(finished);
        session::raw::poll_buffered::<Tag, R, K>(selected, empty)
    }
    .map_err(|error| Rejection::Close(wire::Failure::Route(error).body()))
}
