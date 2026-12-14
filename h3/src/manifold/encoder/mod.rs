pub mod pending;

use pending::Initial;

use crate::{
    conn::{
        self,
        io::{
            Prepared,
            replies::{self, Frame, Pending},
        },
    },
    manifold::{Output, Staged},
    qpack::statics,
    stream::Target,
};
use core::{convert::Infallible, marker::PhantomData, mem::MaybeUninit, ops::ControlFlow};
use dope_quic::stream::{
    release,
    send::{Buffer, Limit},
};
use o3::{
    buffer::{
        storage::{self, inline},
        write::{self, consume},
    },
    mem::slot,
};
use sark_core::{
    http::{
        field::{
            self, Response, date,
            metadata::{
                block::Plan,
                section::{rules, storage::Bytes},
            },
        },
        method,
        payload::response::{
            Body, Encode, Encoded, Method,
            dispatch::{self, Stage, chunk::Chunk, route::PolicyOf},
            encoded,
            status::Code,
        },
    },
    manifold::{
        stream::Boundary,
        task::{StreamSlot, response},
    },
    request::{self, Id},
    route::{Schema, guard},
};
use std::time::Instant;

type Parsed<Q> = <request::Wire as request::Projection<Q>>::Data<Bytes>;
type Clock<'a, R> = (&'a date::Sampled, Instant, PhantomData<fn() -> R>);

pub struct Encoder<
    'a,
    'out,
    'd,
    P: rules::Policy,
    M: release::Mode,
    A = (),
    R = (),
    const METHOD: u8 = { u8::MAX },
    E = conn::Error,
> {
    writer: Writer<'a, 'out, 'd, P, M>,
    method: Method,
    storage: A,
    clock: Clock<'a, (R, E)>,
}

pub struct Writer<'a, 'out, 'd, P: rules::Policy, M: release::Mode> {
    reply: replies::Reply<'a, 'd, P, rules::RejectPush, Plan>,
    limit: &'a Limit,
    target: Target,
    output: slot::Vacant<'out, Pending<'d, Initial<M>>>,
    state: response::State,
    id: Option<Id<'d>>,
}

impl<'out, 'd, P: rules::Policy, M: release::Mode> Writer<'_, 'out, 'd, P, M> {
    fn encode_body<const EXACT: bool, V: encoded::Prepared, S: field::Source>(
        self,
        fields: S,
        body: V,
    ) -> Result<Staged<'out, 'd, M>, conn::Error> {
        let (limit, body) = body.into_parts();
        if const { EXACT && matches!(V::EXACT_MAX, Some(max) if max.get() <= inline::CAPACITY - 2) }
            && limit != 0
            && limit <= inline::CAPACITY - 2
        {
            const { assert!(inline::CAPACITY < 64) }
            if let Some((_, Some(plan))) = const { statics::layout::<S>() } {
                return self.reply.indexed(
                    &plan,
                    fields,
                    (limit, body),
                    self.limit,
                    Initial::new(limit, self.state),
                    self.output,
                );
            }
            let mut frame = inline::Bytes::new();
            replies::append(&mut frame, limit, body)?;
            return self.stage_body(fields, limit, Some(&frame));
        }
        let payload = encode::<EXACT, _>(body, limit).map_err(conn::Error::Build)?;
        let bytes = payload.len();
        self.stage_body(fields, bytes, (bytes != 0).then_some(payload))
    }

    fn stage_body(
        self,
        fields: impl field::Source,
        bytes: usize,
        payload: Option<impl Frame<'d>>,
    ) -> Result<Staged<'out, 'd, M>, conn::Error> {
        let mut prepared = MaybeUninit::uninit();
        let prepared = self
            .reply
            .prepare(self.target, fields, slot::Vacant::new(&mut prepared))?;
        Prepared::defer(
            prepared,
            self.output,
            Initial::new(bytes, self.state),
            payload,
            Boundary::End,
        )
    }
}

impl<'a, 'out, 'd, P: rules::Policy, M: release::Mode, A, R, const METHOD: u8, E>
    Encoder<'a, 'out, 'd, P, M, A, R, METHOD, E>
{
    pub(in crate::manifold) fn new(
        conn: &'a mut conn::Connection<'d, P, rules::RejectPush, Plan>,
        limit: &'a Limit,
        target: Target,
        method: Method,
        (output, storage): (slot::Vacant<'out, Pending<'d, Initial<M>>>, A),
        state: response::State,
        (clock, now): (&'a date::Sampled, Instant),
    ) -> Self {
        Self {
            writer: Writer {
                reply: conn.reply(),
                limit,
                target,
                output,
                state,
                id: None,
            },
            method,
            storage,
            clock: (clock, now, PhantomData),
        }
    }
}

impl<'a, 'out, 'd, P: rules::Policy, M: release::Mode, const METHOD: u8>
    Encoder<'a, 'out, 'd, P, M, (), (), METHOD>
{
    pub(in crate::manifold) fn status(
        self,
        status: Code,
    ) -> Result<Staged<'out, 'd, M>, conn::Error> {
        check(status)?;
        let stamp = <Self as Stage<'d, dispatch::Never>>::stamp(&self);
        let fields = date::Dated::new(Response::new(status, ()), stamp);
        self.writer.stage_body(fields, 0, None::<Buffer<'d>>)
    }

    pub fn consume<D, V, A>(
        mut self,
        id: Id<'d>,
        value: V,
        source: A,
    ) -> Output<'out, 'd, M, A::Owner>
    where
        D: PolicyOf,
        V: dispatch::Emit<'d, 'd, D, Infallible>,
        A: StreamSlot<V::Stream>,
    {
        self.writer.id = Some(id);
        value.consume(Encoder::<_, _, _, D, METHOD> {
            writer: self.writer,
            method: self.method,
            storage: source,
            clock: (self.clock.0, self.clock.1, PhantomData),
        })
    }

    pub fn admit<Q, G, A>(
        self,
        raw: Parsed<Q>,
        method: &method::Method,
        app: &A,
    ) -> ControlFlow<Result<Staged<'out, 'd, M>, conn::Error>, Parsed<Q>>
    where
        Q: Schema,
        G: guard::Guard<A>,
    {
        let head = raw.owner();
        let check =
            guard::Head::from_parts(method, head.form(), Some(head.path()), head.authority());
        if let ControlFlow::Break(reply) = G::check::<Infallible>(check, app) {
            let result = <_ as dispatch::Emit<'_, 'd, (), Infallible>>::consume(reply, self);
            return ControlFlow::Break(result.map(|output| output.0));
        }
        ControlFlow::Continue(raw)
    }
}

fn encode<'d, const EXACT: bool, B: Encode>(
    body: B,
    limit: usize,
) -> Result<Buffer<'d>, storage::BuildError<consume::Error>> {
    if B::MAX_LEN <= inline::CAPACITY {
        let mut bytes = inline::Bytes::new();
        let mut output = bytes
            .try_reserve(limit)
            .map_err(storage::BuildError::Build)?;
        let written = Encoded::<EXACT>.write(body, write::raw::Slice::new(output.as_mut()))?;
        output.commit();
        bytes.truncate(written);
        Ok(Buffer::Inline(bytes))
    } else if EXACT {
        Encoded::<true>.build(body, limit).map(Buffer::Complete)
    } else {
        Encoded::<false>.build(body, limit).map(Buffer::Allocated)
    }
}

fn check(status: Code) -> Result<(), conn::Error> {
    if status.is_info() {
        Err(conn::Error::Informational(status))
    } else {
        Ok(())
    }
}

impl<'a, 'out, 'd, P, M, A, R, S, const METHOD: u8, E> Stage<'d, S>
    for Encoder<'a, 'out, 'd, P, M, A, R, METHOD, E>
where
    R: PolicyOf,
    P: rules::Policy,
    M: release::Mode,
    A: StreamSlot<S>,
    E: From<conn::Error>,
{
    type Stamp = R::Stamp;
    type Entry = Method;
    type Grant = ();
    type Target = Writer<'a, 'out, 'd, P, M>;
    type Storage = A;
    type Done = Output<'out, 'd, M, A::Owner, E>;

    const METHOD: u8 = METHOD;

    fn stamp(&self) -> Option<Self::Stamp> {
        <R::Stamp as date::Value>::at(self.clock.0, self.clock.1)
    }

    fn split(self) -> (Self::Entry, Self::Target, Self::Storage) {
        (self.method, self.writer, self.storage)
    }

    fn admit(
        entry: Method,
        status: Code,
        method: Option<Method>,
    ) -> Result<((), Method), Self::Done> {
        check(status).map_err(E::from).map_err(Err)?;
        Ok(((), method.unwrap_or(entry)))
    }

    fn prepare<V: Body<'d, Infallible>>(
        (): (),
        ready: Self::Target,
        storage: A,
        fields: impl field::Source,
        body: V,
        source: Option<S>,
    ) -> Self::Done {
        let bytes = body.len();
        let body = body.try_prepare().map_err(conn::Error::Response)?;
        let mut prepared = MaybeUninit::uninit();
        let prepared =
            ready
                .reply
                .prepare(ready.target, fields, slot::Vacant::new(&mut prepared))?;
        let (state, boundary) = if source.is_some() {
            (response::State::Streaming, Boundary::More)
        } else {
            (ready.state, Boundary::End)
        };
        let mut initial = Initial::new(bytes, state);
        let body = V::store::<false, (), Initial<M>>(body, &mut initial, ready.id);
        let output = Prepared::defer(prepared, ready.output, initial, body, boundary)?;
        Ok((output, storage.insert(source)))
    }

    fn encode<const EXACT: bool>(
        (): (),
        ready: Self::Target,
        storage: A,
        fields: impl field::Source,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        let body = body
            .try_prepare()
            .map_err(|error| conn::Error::Size(error.discard().into()))?;
        let output = ready.encode_body::<EXACT, _, _>(fields, body)?;
        Ok((output, storage.insert(None)))
    }

    fn resident(
        (): (),
        ready: Self::Target,
        storage: A,
        fields: impl field::Source,
        body: Chunk<'d>,
        bytes: usize,
    ) -> Self::Done
    where
        S: From<Chunk<'d>>,
    {
        let body = replies::try_data(body).map_err(|failed| failed.0)?;
        let mut prepared = MaybeUninit::uninit();
        let prepared =
            ready
                .reply
                .prepare(ready.target, fields, slot::Vacant::new(&mut prepared))?;
        let (reply, source) = Prepared::resident(
            prepared,
            ready.output,
            [
                Initial::new(bytes, ready.state),
                Initial::new(0, response::State::Streaming),
            ],
            body,
            ready.limit,
        )?;
        Ok((reply, storage.insert(source.map(S::from))))
    }
}
