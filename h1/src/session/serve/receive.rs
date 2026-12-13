use crate::{
    Cursor,
    server::deadline,
    session::{self, serve},
    wire::{
        self,
        body::{Complete, Inline, Payload},
        head::Connection,
        parsing::{Reason, Rejection},
        read,
    },
};
use core::{
    borrow::Borrow,
    num::NonZero,
    ops::{ControlFlow, RangeTo},
};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use o3::{
    base::{cell::region, num},
    buffer::{self, storage, write::consume::Consume as _},
    mem::slot,
};
use sark_core::http::h1::framing::RequestBody;
use sark_core::{
    body::{self, admit, credit, flow, ingress},
    life::{self, exchange, sequence},
    route,
};

type Buffered<'ranges, 'root, 'd, C, I, Permit> = Result<
    ControlFlow<
        bool,
        (
            (
                super::Received<'ranges, 'root, 'd, C, I>,
                super::Scan<'d, C>,
            ),
            Permit,
        ),
    >,
    Rejection<'d>,
>;

type Completed<'slot, 'd, Q, B> = (
    slot::Occupied<'slot, super::HeadData<Q, storage::Shared>>,
    flow::Flushed<'slot, super::InputBody<'d, Q, admit::Open, B>>,
);

type Live<'s, 'd, Q, K, B, F, S, T> = serve::Selected<'s, super::BufferedIn<'d, Q, K, B, F>, S, T>;
type Resumed<A> = Option<(Complete, A)>;

#[derive(Default)]
pub struct Receive {
    pub chunked: read::Chunked,
    pub ranges: ingress::Ranges,
    pub(in crate::session) discard: usize,
    pub(in crate::session) partial: bool,
}

impl Receive {
    pub(super) fn advance<'a, 'c, 'f>(
        &mut self,
        prefix: buffer::raw::Input<&'a mut Cursor<'c, 'f>, RangeTo<usize>>,
        connect: &mut Connection,
        discard: usize,
        next: Connection,
    ) -> &'a mut Cursor<'c, 'f> {
        let rest: &mut Cursor<'c, 'f> = prefix.into();
        if discard != 0 {
            self.discard = discard - rest.consume_max(discard);
        }
        *connect = connect.join(next);
        rest
    }

    pub(super) fn buffered<
        'root,
        'sum,
        'ranges,
        'data,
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
        I: Inline<'data>,
        F,
        C,
        S: slot::Shape,
        T: num::raw::Word,
        G,
    >(
        &'ranges mut self,
        space: &'root mut slot::Space<'sum, S, G>,
        reserve: slot::Reserve<'sum, S, T, G>,
        head: &mut super::RequestHead<'_, &'data O, Q>,
        message: serve::Message<conn::Id<'d, ID>, P::Id>,
        framing: RequestBody,
        mut proof: E,
    ) -> Buffered<'ranges, 'root, 'd, P::Codec, I, slot::Reserve<'sum, S, T, G>>
    where
        ID: Identity + 'root,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
        D: super::Head<'env, 'd, ID, W, L, OP, Schema = Q>,
        Q: route::Schema<Head: super::Read<Q>> + 'root,
        P: serve::Buffering<'d, Q> + 'root,
        E: credit::Evidence,
        O: serve::ReadHead<'input, 'cursor, 'fresh, Q, Q::Head, D::Line>,
        O::Head: Borrow<super::QueryInput<Q, O::Wire>>,
        F: serve::Paths<
                S,
                serve::BufferedSlot<'d, Q, P, conn::Id<'d, ID>, NonZero<usize>, read::Fixed>,
            >,
        C: serve::Paths<S, serve::BufferedSlot<'d, Q, P, conn::Id<'d, ID>, usize, ()>, Permit = ()>,
    {
        let limit = &D::LIMIT;
        let limits = limit.chunked();
        let frame = match framing {
            RequestBody::Fixed(declared) => {
                let bound = admit::Bound::try_fixed(declared, limit.maximum())
                    .map_err(|_bound| wire::Failure::PayloadTooLarge)?;
                RequestBody::Fixed((bound, F::admit(limits.is_bodyless())?))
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
        let intake = <serve::BodyBuffer<'d, P::Codec> as flow::Buffer<'d>>::INTAKE;
        let complete = match frame {
            RequestBody::Empty => (start, Payload::Empty),
            RequestBody::Fixed((bound, _)) if !FULL && intake == body::Intake::Discard => {
                (start, Payload::Inline(I::admit(bound, None)))
            }
            RequestBody::Fixed((bound, permit)) => {
                let input = head.origin.input();
                let declared = bound.declared();
                let bytes = input.as_slice();
                let total = if const { D::LIMIT.maximum() <= usize::MAX - u32::MAX as usize } {
                    start + declared.get()
                } else {
                    start
                        .checked_add(declared.get())
                        .ok_or(wire::Failure::PayloadTooLarge)?
                };
                match bytes.get(start..total) {
                    Some(bytes) => {
                        <serve::BodyBuffer<'d, P::Codec> as flow::Buffer<'d>>::scan(
                            &mut scan, bytes,
                        );
                        (total, Payload::Inline(I::admit(bound, Some(bytes))))
                    }
                    None => {
                        let used = bytes.len();
                        let bytes = bytes.get(start..).ok_or(wire::Failure::BadRequest)?;
                        let left = NonZero::<usize>::MIN.saturating_add(total - used - 1);
                        return region::Seed::scope(&mut (), |seed, ()| {
                            let (parent, children) = seed.split();
                            let (request, tail, join) =
                                F::place(permit, space, &reserve).fields(parent);
                            let (pages, meta, pair) = tail.split(children);
                            let (frame, mut pages) = read::Fixed::begin::<P::Codec, _>(
                                bytes, declared, left, &mut scan, pages, ranges,
                            )
                            .map_err(wire::Failure::Fixed)?;
                            let fields = head.retained::<Q, D::Line>()?;
                            let track = admit::Track::new(bound, intake.retention());
                            let (request, account, work) = P::initialize::<BUILD, _, _>(
                                request,
                                serve::Partial {
                                    pages: pages.get_mut(),
                                    scan,
                                    track,
                                },
                                fields,
                                message.id,
                                proof,
                            )?;
                            let tail = pair.insert(pages, meta.insert((account, frame)));
                            let live =
                                join.insert(message.response, message.exchange, request, tail);
                            F::publish(permit, reserve, live, work);
                            Ok(ControlFlow::Break(work))
                        });
                    }
                }
            }
            RequestBody::Chunked => {
                return region::Seed::scope(&mut (), |seed, ()| {
                    let (parent, children) = seed.split();
                    let (request, tail, join) = C::place((), space, &reserve).fields(parent);
                    let (pages, meta, pair) = tail.split(children);
                    let (parsed, mut pages) = chunked
                        .decode::<P::Codec, _>(
                            head.origin.input(),
                            start,
                            limits,
                            &mut scan,
                            pages,
                            ranges,
                        )
                        .map_err(wire::Failure::Chunk)?;
                    if let Some((consumed, flow)) = parsed {
                        let payload = chunked
                            .payload::<P::Codec, I>(flow, pages.into(), ranges)
                            .map_err(wire::Failure::Chunk)?;
                        drop(proof);
                        return Ok(ControlFlow::Continue((
                            ((consumed, payload), scan),
                            reserve,
                        )));
                    }
                    let fields = head.retained::<Q, D::Line>()?;
                    let maximum = limits.body_bytes();
                    let track =
                        admit::Plan::new(intake.retention(), maximum, admit::Length::Unknown)
                            .try_open(maximum)
                            .map_err(wire::Failure::Admission)?;
                    let (request, account, work) = P::initialize::<BUILD, _, _>(
                        request,
                        serve::Partial {
                            pages: pages.get_mut(),
                            scan,
                            track,
                        },
                        fields,
                        message.id,
                        proof,
                    )?;
                    let tail = pair.insert(pages, meta.insert((account, ())));
                    let live = join.insert(message.response, message.exchange, request, tail);
                    C::publish((), reserve, live, work);
                    Ok(ControlFlow::Break(work))
                });
            }
        };
        drop(proof);
        Ok(ControlFlow::Continue(((complete, scan), reserve)))
    }
}

pub(super) fn resume<
    'slot,
    'd: 'slot,
    B: admit::Extent,
    Frame,
    E,
    Q: route::Schema,
    L: sequence::Mode<K>,
    K: Copy,
    S: slot::Shape,
    T: num::raw::Word,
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
    mut storage: Live<'slot, 'd, Q, K, B, Frame, S, T>,
    progress: Result<Option<Complete>, E>,
    input: &mut crate::Cursor<'_, '_>,
    life: &mut L,
    exchange: exchange::Id<K, u64>,
) -> Resumed<Live<'slot, 'd, Q, K, B, Frame, S, T>>
where
    E: From<ingress::Error>,
    wire::Failure: From<E>,
{
    let ranges = &mut turn.receive.ranges;
    let progress = match progress {
        Ok(Some(complete)) if <Q::Body as flow::Buffer<'d>>::INTAKE == body::Intake::Retain => {
            let ingress = &mut storage.get_mut().body.0;
            match flow::Ingress::<'d, Q::Body>::flush(ingress, ranges) {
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
            serve::Input::cancel(storage.withdraw(), life);
            life.diagnostic(&error);
            turn.writer.output.reason = Some(error.reason());
            return None;
        }
    };
    turn.progress.body = deadline::Body::Progress;
    if complete.is_none() {
        input.consume_max(usize::MAX);
    }
    let mut event = life.body(exchange);
    let selected = storage.get_mut();
    if let Err(failure) = append(&mut selected.body.0, &mut selected.head.body, &mut event) {
        let (_, request, tail) = storage.withdraw().split();
        discard(request, &mut event);
        drop(event);
        life.diagnostic(&failure);
        life.reject(exchange);
        drop(tail);
        turn.writer.output.reason = Some(failure.reason());
        return None;
    }
    drop(event);
    complete.map(|done| (done, storage))
}

pub(super) fn append<'d, C: flow::Buffer<'d>, B: admit::Extent, E: credit::Evidence>(
    ingress: &mut C::Ingress,
    body: &mut serve::Body<'d, C, admit::Open, C::Parts, B>,
    event: &mut E,
) -> Result<(), wire::Failure> {
    if C::INTAKE != body::Intake::Retain {
        return Ok(());
    }
    flow::Ingress::<'d, C>::append_to(ingress, body, event).map_err(|error| match error {
        flow::PushError::Body(error) => wire::Failure::Admission(error),
        flow::PushError::Codec(rejected) => wire::Failure::Assembly(rejected.discard()),
    })
}

pub(super) fn discard<'d, H, C: flow::Buffer<'d>, B: admit::Extent, E: credit::Evidence>(
    request: slot::Occupied<'_, serve::Plain<'d, impl Copy, H, C, admit::Open, B>>,
    event: &mut E,
) {
    if C::INTAKE == body::Intake::Scan {
        drop(request);
    } else {
        let (_, head, body) = request.split();
        let amount = body.retained();
        drop(body);
        amount.released(event, credit::Disposition::Discarded);
        drop(head);
    }
}

pub(super) fn complete_parts<
    'slot,
    'd: 'slot,
    B: admit::Extent,
    Frame,
    Q: route::Schema,
    K: Copy,
    L: sequence::Mode<K>,
    S: slot::Shape,
    T: num::raw::Word,
>(
    storage: Live<'slot, 'd, Q, K, B, Frame, S, T>,
    body_len: usize,
    life: &mut L,
    exchange: exchange::Id<K, u64>,
    reason: &mut Option<Reason<'d>>,
) -> Option<Completed<'slot, 'd, Q, B>> {
    life.observe(life::Event::InputFinished(exchange));
    let (_, request, tail) = storage.withdraw().split();
    let (_, head, owner) = request.split();
    let body = match flow::Receiver::buffer(owner, body_len) {
        Ok(body) => body,
        Err(rejected) => {
            let (owner, error) = rejected.into_parts();
            let amount = owner.retained();
            drop(owner);
            if <Q::Body as flow::Buffer<'d>>::INTAKE != body::Intake::Scan {
                amount.released(&mut life.body(exchange), credit::Disposition::Discarded);
            }
            *reason = Some(session::reject::<_, _, false>(
                life,
                exchange,
                Rejection::Failed(wire::Failure::Admission(error)),
            ));
            drop(head);
            return None;
        }
    };
    drop(tail);
    let amount = body.retained();
    if <Q::Body as flow::Buffer<'d>>::INTAKE != body::Intake::Scan {
        amount.released(&mut life.body(exchange), credit::Disposition::Admitted);
    }
    Some((head, body))
}
