use crate::{
    server::deadline,
    session::{self, Empty},
    wire::{
        self, InputError,
        body::{Complete, Payload},
        head::Connection,
        parsing::Rejection,
    },
};
use core::{num::NonZero, ptr, task::Poll};
use dope::{
    core::driver::route::Identity,
    manifold::network::{conn::egress::exec, listener::conn, wire::Spec},
    net::link::egress::data,
};
use o3::mem::slot;
use sark_core::{
    body::{self, admit, credit, flow, ingress},
    decode,
    life::{self, exchange, sequence},
    manifold::Content,
    route,
};
use sark_http::h1::framing;

pub(super) type Received<'ranges, 'slot, 'd, C> = (usize, Payload<'ranges, 'slot, 'd, C>);

pub(super) struct Decode<'s, S> {
    pub(super) frame: framing::RequestBody<admit::Bound<NonZero<usize>>>,
    pub(super) scan: &'s mut S,
}

#[derive(Default)]
pub struct Receive {
    pub chunked: wire::raw::Chunked,
    pub ranges: ingress::Ranges,
    pub(in crate::session) discard: usize,
}

impl Receive {
    /// # Safety
    /// The empty route root has the supplied Fixed/Chunked layouts and tags.
    /// Its ranges and state are the original disjoint fields; head facts retain their issuer.
    pub(super) unsafe fn buffered<
        'root,
        'ranges,
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'd: 'root,
        const FRESH: bool,
        const FULL: bool,
        const BUILD: bool,
        Tag: Copy,
        Root,
        Q,
        P,
        Line,
        O,
        K: Copy,
        E,
    >(
        &'ranges mut self,
        state: &'root mut Root,
        head: &session::raw::Parsed<O, Q::RawHeaders, Q::RawParams>,
        message: session::raw::Message<K, P::Id>,
        decoder: Decode<'_, session::raw::Scan<'d, P::Codec>>,
        route: session::raw::InputRoute<Tag, P::Work<Tag>>,
        proof: E,
    ) -> Result<Option<Received<'ranges, 'root, 'd, P::Codec>>, Rejection<'d>>
    where
        Q: route::Schema,
        P: session::raw::Buffering<'d, Q>,
        E: credit::Evidence,
        O: session::raw::ReadHead<'input, 'cursor, 'fresh, FRESH, Q, Q::Head, Line>,
    {
        let head_len = head.end.wire_len();
        let start = if FRESH { head_len.get() as usize } else { 0 };
        let input = head.origin.input();
        let Decode { frame, scan } = decoder;
        let Self {
            chunked, ranges, ..
        } = self;
        let root = ptr::from_mut(state);
        let intake = <session::raw::BodyBuffer<'d, P::Codec> as flow::raw::Buffer<'d>>::INTAKE;
        let complete = match frame {
            framing::RequestBody::Empty => (start, Payload::Empty),
            framing::RequestBody::Fixed(bound) if !FULL && intake == body::Intake::Discard => {
                (start, Payload::Inline(bound))
            }
            framing::RequestBody::Fixed(bound) => {
                let declared = bound.declared();
                let bytes = input.as_slice();
                let total = start
                    .checked_add(declared.get())
                    .ok_or(wire::Failure::PayloadTooLarge)?;
                match bytes.get(start..total) {
                    Some(bytes) => {
                        <session::raw::BodyBuffer<'d, P::Codec> as flow::raw::Buffer<'d>>::scan(
                            scan, bytes,
                        );
                        (total, Payload::Inline(bound))
                    }
                    None => {
                        let selected = root.cast::<session::raw::BufferedSlot<
                            'd,
                            Q,
                            P,
                            Tag,
                            K,
                            NonZero<usize>,
                            wire::raw::Fixed,
                        >>();
                        let mut pages = unsafe {
                            slot::raw::Vacant::new(
                                &mut *ptr::addr_of_mut!((*selected).ingress).cast(),
                            )
                        };
                        let used = bytes.len();
                        let bytes = bytes.get(start..).ok_or(wire::Failure::BadRequest)?;
                        let left = NonZero::<usize>::MIN.saturating_add(total - used - 1);
                        let frame = unsafe {
                            wire::raw::Fixed::begin::<P::Codec>(
                                bytes,
                                declared,
                                left,
                                scan,
                                pages.get_mut(),
                                ranges,
                            )
                        }
                        .map_err(wire::Failure::Fixed)?;
                        // SAFETY: begin initialized this same slot before returning Ok.
                        let pages = unsafe { pages.assume_init() };
                        let fields = unsafe { head.retained::<FRESH, Q, Line>() }?;
                        let track = admit::Track::new(bound, intake.retention());
                        unsafe {
                            P::initialize::<BUILD, Tag, _, _, _, _>(
                                selected,
                                session::raw::Partial {
                                    pages,
                                    scan: *scan,
                                    track,
                                    frame,
                                    empty: route.empty,
                                    phase: route.fixed,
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
            framing::RequestBody::Chunked => {
                let selected =
                    root.cast::<session::raw::BufferedSlot<'d, Q, P, Tag, K, usize, ()>>();
                let mut pages = unsafe {
                    slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).ingress).cast())
                };
                let parsed = unsafe {
                    chunked.decode::<P::Codec>(
                        input,
                        start,
                        route.limits,
                        scan,
                        pages.get_mut(),
                        ranges,
                    )
                }
                .map_err(wire::Failure::Chunk)?;
                // SAFETY: decode initialized this same slot before returning either successful outcome.
                let pages = unsafe { pages.assume_init() };
                match parsed {
                    Some((consumed, flow)) => {
                        let payload = unsafe { chunked.payload::<P::Codec>(flow, pages, ranges) }
                            .map_err(wire::Failure::Chunk)?;
                        (consumed, payload)
                    }
                    None => {
                        let fields = unsafe { head.retained::<FRESH, Q, Line>() }?;
                        let maximum = route.limits.body_bytes();
                        let track =
                            admit::Plan::new(intake.retention(), maximum, admit::Length::Unknown)
                                .try_open(maximum)
                                .map_err(wire::Failure::Admission)?;
                        unsafe {
                            P::initialize::<BUILD, Tag, _, _, _, _>(
                                selected,
                                session::raw::Partial {
                                    pages,
                                    scan: *scan,
                                    track,
                                    frame: (),
                                    empty: route.empty,
                                    phase: route.chunked,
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
        Ok(Some(complete))
    }
}

impl<'d, A, S, T: crate::switch::Engine<'d>, C, K: Copy> session::raw::Turn<'_, 'd, A, S, T, C, K> {
    /// # Safety
    /// The storage is the live input whose decoder returned this progress.
    pub(super) unsafe fn resume_input<
        Tag: Copy,
        B: admit::Extent,
        Frame,
        E,
        Q: route::Schema,
        L: sequence::Mode<K>,
    >(
        &mut self,
        storage: &mut slot::raw::Vacant<'_, session::raw::BufferedInput<'d, Tag, Q, K, B, Frame>>,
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
        let ranges = &mut self.receive.ranges;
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
                ranges.clear();
                life.diagnostic(&error);
                self.writer.output.reason = Some(error.body());
                return None;
            }
        };
        self.progress.body = deadline::Body::Progress;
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
            ranges.clear();
            self.writer.output.reason = Some(failure.body());
            return None;
        }
        drop(event);
        complete
    }
}

impl Receive {
    pub(super) fn advance(
        &mut self,
        rest: &mut crate::Cursor<'_, '_>,
        connect: &mut Connection,
        consumed: usize,
        discard: usize,
        next: Connection,
    ) -> Result<(), InputError> {
        if let Err(error) = rest.advance(consumed) {
            self.ranges.clear();
            return Err(error);
        }
        if discard != 0 {
            self.discard = discard - rest.consume_max(discard);
        }
        self.ranges.clear();
        *connect = connect.join(next);
        Ok(())
    }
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
    'out,
    'a,
    'w,
    'd: 'slot + 'a + 'w,
    Tag: Copy,
    B: admit::Extent,
    Frame,
    Q: route::Schema,
    ID,
    W,
    F,
    M,
    L,
    A,
>(
    mut storage: slot::raw::Vacant<
        'slot,
        session::raw::BufferedInput<'d, Tag, Q, conn::Id<'d, ID>, B, Frame>,
    >,
    body_len: usize,
    life: &mut L,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    empty: Tag,
    writer: &mut session::Writer<'_, 'd, A, L::Session, L::Response>,
    native: &mut Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, F>, L::TransportTag, M>,
) -> Option<slot::Occupied<'slot, super::InputBody<'d, Q, admit::Buffered>>>
where
    ID: Identity,
    W: Spec + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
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
        unsafe { slot::raw::Vacant::new(&mut *ptr::from_mut(body).cast()).assume_init() };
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
                &mut writer.output.reason,
            );
            unsafe {
                ptr::drop_in_place(fields);
            }
            unsafe {
                ptr::drop_in_place(ingress);
            }
            writer.rewind(native);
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
            let error = <R::Codec as flow::raw::Codec<'d>>::reject(&error);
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
        > = slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).request).cast())
            .assume_init();
        Ok(Poll::Ready(decode::raw::Buffered::finish::<R>(owner, part)))
    }
}
