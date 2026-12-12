use crate::{
    Cursor,
    server::deadline,
    session,
    wire::{
        self,
        body::{Complete, Payload},
        head::Connection,
        parsing::Rejection,
    },
};
use core::{
    borrow::Borrow,
    num::NonZero,
    ops::RangeTo,
    ptr::{self, NonNull},
    task::Poll,
};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use o3::{buffer, buffer::bytes::window::Snapshot, mem::slot};
use sark_core::{
    body::{self, admit, credit, flow, ingress},
    decode,
    life::{self, exchange, sequence},
    route,
};
use sark_http::{h1::framing::RequestBody, payload::fixed};

type Buffered<'ranges, 'root, 'd, C> =
    Result<Option<(super::Received<'ranges, 'root, 'd, C>, super::Scan<'d, C>)>, Rejection<'d>>;

#[derive(Default)]
pub struct Receive {
    pub chunked: wire::raw::Chunked,
    pub ranges: ingress::Ranges,
    pub(in crate::session) discard: usize,
    pub(in crate::session) partial: bool,
}

impl Receive {
    pub(super) fn advance(
        &mut self,
        prefix: buffer::raw::Input<&mut Cursor<'_, '_>, RangeTo<usize>>,
        connect: &mut Connection,
        discard: usize,
        next: Connection,
    ) {
        let (rest, prefix) = prefix.into_parts();
        match rest {
            Cursor::Borrowed((_, bytes)) => {
                // SAFETY: the admitted prefix belongs to these unchanged visible bytes.
                *bytes = unsafe { bytes.get_unchecked(prefix.end..) };
            }
            Cursor::Buffered(source) => {
                // SAFETY: the snapshot owns the exact visible bytes of this cursor.
                Snapshot::consume(unsafe { buffer::raw::Input::from_parts(&mut **source, prefix) });
            }
        }
        if discard != 0 {
            self.discard = discard - rest.consume_max(discard);
        }
        *connect = connect.join(next);
    }

    /// # Safety
    /// The empty route root has the supplied Fixed/Chunked layouts and tags.
    /// Its ranges and state are disjoint. A fresh head ends in its unchanged origin.
    pub(super) unsafe fn buffered<
        'root,
        'ranges,
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'env,
        'd: 'root,
        const FULL: bool,
        const BUILD: bool,
        const OP: usize,
        D,
        Q,
        P,
        O,
        ID,
        W,
        L,
        E,
    >(
        &'ranges mut self,
        state: &'root mut D::Request,
        head: &mut super::Parsed<O, Q::RawHeaders, Q::RawParams>,
        message: session::raw::Message<conn::Id<'d, ID>, P::Id>,
        framing: RequestBody,
        work: [P::Work<D::Tag>; 2],
        mut proof: E,
    ) -> Buffered<'ranges, 'root, 'd, P::Codec>
    where
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
        D: super::Head<'env, 'd, ID, W, L, OP, Schema = Q>,
        Q: route::Schema,
        P: session::raw::Buffering<'d, Q>,
        E: credit::Evidence,
        O: session::raw::ReadHead<'input, 'cursor, 'fresh, Q, Q::Head, D::Line>,
        O::Head: Borrow<super::QueryInput<Q, O::Wire>>,
    {
        let limit = &D::LIMIT;
        let limits = limit.chunked();
        let frame = match framing {
            RequestBody::Fixed(declared) => {
                let bound = admit::Bound::try_fixed(declared, limit.maximum())
                    .map_err(|_bound| wire::Failure::PayloadTooLarge)?;
                if limits.is_bodyless() {
                    return Err(wire::Failure::BadRequest.into());
                }
                RequestBody::Fixed(bound)
            }
            RequestBody::Chunked => RequestBody::Chunked,
            RequestBody::Empty => RequestBody::Empty,
        };
        credit::Mutation::Head.record(&mut proof);
        head.fields
            .admit::<Q, O::Wire>(head.origin.head().borrow())
            .map_err(Rejection::Close)?;
        let mut scan = Default::default();
        let start = head.end.wire_len().get() as usize;
        let Self {
            chunked, ranges, ..
        } = self;
        let root = ptr::from_mut(state);
        let intake = <session::raw::BodyBuffer<'d, P::Codec> as flow::raw::Buffer<'d>>::INTAKE;
        let complete = match frame {
            RequestBody::Empty => (start, Payload::Empty),
            RequestBody::Fixed(bound) if !FULL && intake == body::Intake::Discard => {
                (start, Payload::Inline(bound, NonNull::dangling()))
            }
            RequestBody::Fixed(bound) => {
                let input = head.origin.input();
                let declared = bound.declared();
                let bytes = input.as_slice();
                let total = if const { D::LIMIT.maximum() <= usize::MAX - u32::MAX as usize } {
                    // SAFETY: start is a u32, and fixed admission bounded declared.
                    unsafe { start.unchecked_add(declared.get()) }
                } else {
                    start
                        .checked_add(declared.get())
                        .ok_or(wire::Failure::PayloadTooLarge)?
                };
                match bytes.get(start..total) {
                    Some(bytes) => {
                        <session::raw::BodyBuffer<'d, P::Codec> as flow::raw::Buffer<'d>>::scan(
                            &mut scan, bytes,
                        );
                        (total, Payload::Inline(bound, NonNull::from(bytes).cast()))
                    }
                    None => {
                        let selected = root.cast::<session::raw::BufferedSlot<
                            'd,
                            Q,
                            P,
                            D::Tag,
                            conn::Id<'d, ID>,
                            NonZero<usize>,
                            wire::raw::Fixed,
                        >>();
                        let used = bytes.len();
                        let bytes = bytes.get(start..).ok_or(wire::Failure::BadRequest)?;
                        let left = NonZero::<usize>::MIN.saturating_add(total - used - 1);
                        let (frame, pages) = unsafe {
                            wire::raw::Fixed::begin::<P::Codec>(
                                bytes,
                                declared,
                                left,
                                &mut scan,
                                &mut *ptr::addr_of_mut!((*selected).ingress).cast(),
                                ranges,
                            )
                        }
                        .map_err(wire::Failure::Fixed)?;
                        let fields = unsafe { head.retained::<Q, D::Line>() }?;
                        let track = admit::Track::new(bound, intake.retention());
                        unsafe {
                            P::initialize::<BUILD, _, _, _, _, _>(
                                selected,
                                session::raw::Partial {
                                    pages,
                                    scan,
                                    track,
                                    frame,
                                    empty: D::EMPTY_TAG,
                                    phase: (D::FIXED_TAG, work[0]),
                                },
                                fields,
                                message,
                                proof,
                            )
                        }?;
                        return Ok(None);
                    }
                }
            }
            RequestBody::Chunked => {
                let selected = root.cast::<session::raw::BufferedSlot<
                    'd,
                    Q,
                    P,
                    D::Tag,
                    conn::Id<'d, ID>,
                    usize,
                    (),
                >>();
                let (parsed, pages) = unsafe {
                    chunked.decode::<P::Codec>(
                        head.origin.input(),
                        start,
                        limits,
                        &mut scan,
                        &mut *ptr::addr_of_mut!((*selected).ingress).cast(),
                        ranges,
                    )
                }
                .map_err(wire::Failure::Chunk)?;
                match parsed {
                    Some((consumed, flow)) => {
                        let payload = unsafe { chunked.payload::<P::Codec>(flow, pages, ranges) }
                            .map_err(wire::Failure::Chunk)?;
                        (consumed, payload)
                    }
                    None => {
                        let fields = unsafe { head.retained::<Q, D::Line>() }?;
                        let maximum = limits.body_bytes();
                        let track =
                            admit::Plan::new(intake.retention(), maximum, admit::Length::Unknown)
                                .try_open(maximum)
                                .map_err(wire::Failure::Admission)?;
                        unsafe {
                            P::initialize::<BUILD, _, _, _, _, _>(
                                selected,
                                session::raw::Partial {
                                    pages,
                                    scan,
                                    track,
                                    frame: (),
                                    empty: D::EMPTY_TAG,
                                    phase: (D::CHUNKED_TAG, work[1]),
                                },
                                fields,
                                message,
                                proof,
                            )
                        }?;
                        return Ok(None);
                    }
                }
            }
        };
        drop(proof);
        Ok(Some((complete, scan)))
    }
}

/// # Safety
/// The storage is the live input whose decoder returned this progress.
pub(super) unsafe fn resume<
    'd,
    Tag: Copy,
    B: admit::Extent,
    Frame,
    E,
    Q: route::Schema,
    L: sequence::Mode<K>,
    K: Copy,
>(
    turn: &mut super::Turn<
        '_,
        'd,
        impl Sized,
        impl Sized,
        impl crate::switch::Engine<'d>,
        impl Sized,
        K,
    >,
    storage: &mut slot::Vacant<'_, session::raw::BufferedInput<'d, Tag, Q, K, B, Frame>>,
    progress: Result<Option<Complete>, E>,
    input: &mut crate::Cursor<'_, '_>,
    life: &mut L,
    exchange: exchange::Id<K, u64>,
    empty: Tag,
) -> Option<Complete>
where
    E: From<ingress::Error>,
    wire::Failure: From<E>,
{
    let ranges = &mut turn.receive.ranges;
    let selected = storage.get_mut().as_mut_ptr();
    let session::raw::Input {
        tag,
        request,
        ingress,
        ..
    } = unsafe { &mut *selected };
    let progress = match progress {
        Ok(Some(complete))
            if <Q::Body as flow::raw::Buffer<'d>>::INTAKE == body::Intake::Retain =>
        {
            // SAFETY: the successful parser completed this original ingress/ranges pair.
            match unsafe { flow::raw::Ingress::<'d, Q::Body>::flush(ingress, ranges) } {
                Ok(()) => Ok(Some(complete)),
                Err(error) => Err(E::from(error)),
            }
        }
        other => other,
    };
    let complete = match progress {
        Ok(complete) => complete,
        Err(error) => {
            let error = wire::Failure::from(error);
            {
                let mut event = life.body(exchange);
                *tag = empty;
                unsafe { discard(request, &mut event) };
            }
            exchange.retire(life, life::Outcome::Cancelled);
            unsafe {
                ptr::drop_in_place(ingress);
            }
            life.diagnostic(&error);
            turn.writer.output.reason = Some(error.body());
            return None;
        }
    };
    turn.progress.body = deadline::Body::Progress;
    if complete.is_none() {
        input.consume_max(usize::MAX);
    }
    let mut event = life.body(exchange);
    if let Err(failure) = append(ingress, &mut request.body, &mut event) {
        *tag = empty;
        unsafe { discard(request, &mut event) };
        drop(event);
        life.diagnostic(&failure);
        life.reject(exchange);
        unsafe { ptr::drop_in_place(ingress) };
        turn.writer.output.reason = Some(failure.body());
        return None;
    }
    drop(event);
    complete
}

pub(super) fn append<'d, C: flow::raw::Buffer<'d>, B: admit::Extent, E: credit::Evidence>(
    ingress: &mut C::Ingress,
    body: &mut session::raw::Body<'d, C, admit::Open, C::Parts, B>,
    event: &mut E,
) -> Result<(), wire::Failure> {
    if C::INTAKE != body::Intake::Retain {
        return Ok(());
    }
    flow::raw::Ingress::<'d, C>::append_to(ingress, body, event).map_err(|error| match error {
        flow::PushError::Body(error) => wire::Failure::Admission(error),
        flow::PushError::Codec(rejected) => wire::Failure::Assembly(rejected.discard()),
    })
}

/// # Safety
/// The root is Empty and the selected request owns its initialized head and receiver.
pub(super) unsafe fn discard<
    'd,
    H,
    C: flow::raw::Buffer<'d>,
    P,
    B: admit::Extent,
    E: credit::Evidence,
>(
    request: *mut decode::raw::Buffered<(), H, session::raw::Body<'d, C, P, C::Parts, B>>,
    event: &mut E,
) where
    P: admit::Phase<Storage<'d, C, (), ()> = C::Storage<(), ()>>,
{
    if C::INTAKE == body::Intake::Scan {
        unsafe { ptr::drop_in_place(request) };
    } else {
        let amount = unsafe { (*request).body.retained() };
        unsafe { ptr::drop_in_place(ptr::addr_of_mut!((*request).body)) };
        amount.released(event, credit::Disposition::Discarded);
        unsafe { ptr::drop_in_place(ptr::addr_of_mut!((*request).head)) };
    }
}

/// # Safety
/// The storage owns the completed request and `body_len` is its decoder's exact length.
pub(super) unsafe fn complete_parts<
    'slot,
    'd: 'slot,
    Tag: Copy,
    B: admit::Extent,
    Frame,
    Q: route::Schema,
    K: Copy,
    L: sequence::Mode<K>,
>(
    mut storage: slot::Vacant<'slot, session::raw::BufferedInput<'d, Tag, Q, K, B, Frame>>,
    body_len: usize,
    life: &mut L,
    exchange: exchange::Id<K, u64>,
    empty: Tag,
    reason: &mut Option<fixed::Body<'d>>,
) -> Option<slot::Occupied<'slot, super::InputBody<'d, Q, admit::Buffered>>> {
    let selected = storage.get_mut().as_mut_ptr();

    let session::raw::Input {
        tag,
        request: decode::raw::Buffered {
            head: fields, body, ..
        },
        ingress,
        ..
    } = unsafe { &mut *selected };
    life.observe(life::Event::InputFinished(exchange));
    *tag = empty;
    let owner: slot::Occupied<'_, super::InputBody<'d, Q, admit::Open, B>> =
        unsafe { slot::raw::Adopt::occupied(ptr::from_mut(body).cast()) };
    let body = match flow::raw::Receiver::buffer(owner, body_len) {
        Ok(body) => body,
        Err(rejected) => {
            let (owner, error) = rejected.into_parts();
            let amount = owner.retained();
            drop(owner);
            if <Q::Body as flow::raw::Buffer<'d>>::INTAKE != body::Intake::Scan {
                amount.released(&mut life.body(exchange), credit::Disposition::Discarded);
            }
            session::reject::<_, _, false>(
                life,
                exchange,
                Rejection::Failed(wire::Failure::Admission(error)),
                reason,
            );
            unsafe {
                ptr::drop_in_place(fields);
            }
            unsafe {
                ptr::drop_in_place(ingress);
            }
            return None;
        }
    };
    unsafe {
        ptr::drop_in_place(ingress);
    }
    let amount = body.retained();
    if <Q::Body as flow::raw::Buffer<'d>>::INTAKE != body::Intake::Scan {
        amount.released(&mut life.body(exchange), credit::Disposition::Admitted);
    }
    Some(body)
}

/// # Safety
/// `selected` owns the finished request until polling consumes it and publishes `empty`.
pub(super) unsafe fn poll_buffered<'d, Tag: Copy, R: route::Own<'d>, K: Copy>(
    selected: *mut session::raw::TaskBuffered<'d, Tag, R, K>,
    empty: Tag,
) -> Result<Poll<R::Ready>, route::Reject> {
    let progress = unsafe { &mut (*selected).request.body }.poll(body::DEFAULT_BUILD_STEP_BUDGET);
    let part = match progress {
        Poll::Pending => return Ok(Poll::Pending),
        Poll::Ready(Ok(part)) => part,
        Poll::Ready(Err(error)) => {
            let error = flow::raw::Failure::reject(&error);
            unsafe {
                ptr::addr_of_mut!((*selected).tag).write(empty);
                ptr::drop_in_place(ptr::addr_of_mut!((*selected).request));
            }
            return Err(error);
        }
    };
    unsafe {
        ptr::addr_of_mut!((*selected).tag).write(empty);
        let owner: slot::Occupied<
            '_,
            session::raw::TaskRequest<'d, R, session::raw::Parts<'d, R::Codec>>,
        > = slot::raw::Adopt::occupied(ptr::addr_of_mut!((*selected).request));
        Ok(Poll::Ready(decode::raw::Buffered::finish::<R>(owner, part)))
    }
}
