pub mod pending;

use pending::Initial;

use crate::{
    conn::{self, io::replies::Pending},
    frame::ErrorCode,
    manifold::{Dispatched, Staged},
    stream::Target,
};
use dope_quic::stream::{release, send::Buffer};
use o3::{
    buffer::{
        storage::{self, inline},
        write::{self, consume},
    },
    mem::slot,
};
use sark_core::{
    manifold::{
        self, Invoke,
        stream::Boundary,
        task::response::{self, StreamSlot},
    },
    request,
    route::{Project, Schema, guard},
};
use sark_http::{
    field::{
        self, Response,
        metadata::{
            block::Plan,
            section::{rules, storage::Bytes},
        },
    },
    method,
    payload::{
        fixed,
        response::{
            Body, Content, Encoded, Method, dispatch, encoded, headers,
            status::{self, Code},
        },
    },
    request::Id,
};
use std::{convert::Infallible, fmt::NumBuffer, ops::ControlFlow};

type Output<'s, 'd, M, S> = Result<(Staged<'s, 'd, M>, S), conn::Error>;
type Parsed<Q> = <request::Wire as request::Projection<Q>>::Data<Bytes>;

pub struct Encoder<'a, 'out, 'd, P: rules::Policy, M: release::Mode, A = ()> {
    conn: &'a mut conn::Connection<'d, P, rules::RejectPush, Plan>,
    target: Target,
    method: Method,
    output: slot::raw::Vacant<'out, Pending<'d, Initial<M>>>,
    state: response::State,
    id: Option<Id<'d>>,
    storage: A,
}

impl<'out, 'd, P: rules::Policy, M: release::Mode, A> Encoder<'_, 'out, 'd, P, M, A> {
    fn content(&self, status: Code) -> Result<Content, conn::Error> {
        if status.is_info() {
            return Err(conn::Error::Informational(status));
        }
        Ok(Content::new(self.method, status.as_u16()))
    }

    fn omit(&self, status: Code) -> Result<bool, conn::Error> {
        Ok(matches!(
            self.content(status)?,
            Content::Forbidden | Content::Suppressed | Content::Empty
        ))
    }

    fn empty<S>(self, fields: impl field::Source) -> Output<'out, 'd, M, A::Owner>
    where
        A: StreamSlot<S>,
    {
        let Self {
            conn,
            target,
            output,
            state,
            storage,
            ..
        } = self;
        let prepared = conn.reply().prepare(target, fields)?;
        let reply = prepared.defer(output, Initial::new(0, state), None, Boundary::End)?;
        Ok((reply, storage.insert(None)))
    }

    fn prepare<S, V: Body<'d, Infallible>>(
        self,
        fields: impl field::Source,
        body: V,
        boundary: Boundary,
        source: Option<S>,
    ) -> Output<'out, 'd, M, A::Owner>
    where
        A: StreamSlot<S>,
    {
        let bytes = body.len();
        let body = body.try_prepare().map_err(conn::Error::Response)?;
        let Self {
            conn,
            target,
            output,
            state,
            id,
            storage,
            ..
        } = self;
        let prepared = conn.reply().prepare(target, fields)?;
        let state = if source.is_some() {
            response::State::Streaming
        } else {
            state
        };
        let mut initial = Initial::new(bytes, state);
        let body = V::store::<false, (), Initial<M>>(body, &mut initial, id);
        let output = prepared.defer(output, initial, body, boundary)?;
        Ok((output, storage.insert(source)))
    }
}

impl<'a, 'out, 'd, P: rules::Policy, M: release::Mode> Encoder<'a, 'out, 'd, P, M> {
    pub(in crate::manifold) fn new(
        conn: &'a mut conn::Connection<'d, P, rules::RejectPush, Plan>,
        target: Target,
        method: Method,
        output: slot::raw::Vacant<'out, Pending<'d, Initial<M>>>,
        state: response::State,
    ) -> Self {
        Self {
            conn,
            target,
            method,
            output,
            state,
            id: None,
            storage: (),
        }
    }

    pub(in crate::manifold) fn status(
        self,
        status: Code,
    ) -> Result<Staged<'out, 'd, M>, conn::Error> {
        self.content(status)?;
        let (reply, _) = self.empty::<dispatch::Never>(Response::new(status, ()))?;
        Ok(reply)
    }

    fn bind<A>(self, storage: A) -> Encoder<'a, 'out, 'd, P, M, A> {
        Encoder {
            conn: self.conn,
            target: self.target,
            method: self.method,
            output: self.output,
            state: self.state,
            id: self.id,
            storage,
        }
    }

    pub fn consume<D, V, A>(
        mut self,
        id: Id<'d>,
        value: V,
        source: A,
    ) -> Output<'out, 'd, M, A::Owner>
    where
        V: dispatch::Emit<'d, 'd, D, Infallible>,
        A: StreamSlot<V::Stream>,
    {
        self.id = Some(id);
        value.consume(self.bind(source))
    }

    pub fn dispatch<R, A, B, Storage>(
        self,
        head: <<R::Request as Schema>::Head as request::Projection<R::Request>>::Data<Bytes>,
        body: B,
        app: &A,
        storage: Storage,
    ) -> Dispatched<(Staged<'out, 'd, M>, Storage::Owner)>
    where
        R: manifold::Route<A> + Invoke<'d, A, B, Infallible>,
        Storage: StreamSlot<R::Stream<'d>>,
    {
        let writer = self.bind(storage);
        let result = {
            let view = <<R::Request as Schema>::Head as request::Projection<R::Request>>::borrow::<
                Bytes,
            >(&head);
            let request =
                match <R::Request as Project<'d, B, Infallible>>::try_view::<&[u8]>(&view, body) {
                    Ok(request) => request,
                    Err(error) => {
                        drop(writer);
                        drop(error);
                        return Err(Ok(ErrorCode::Internal));
                    }
                };
            let result = <_ as dispatch::Emit<'_, 'd, R, Infallible>>::consume(
                <R as Invoke<'d, A, B, Infallible>>::invoke::<&[u8]>(request, app),
                writer,
            );
            drop(view);
            result
        };
        let result = result.map_err(Err)?;
        drop(head);
        Ok(result)
    }

    pub fn admit<Q, G, A>(
        self,
        raw: Parsed<Q>,
        method: &method::Method,
        app: &A,
    ) -> ControlFlow<Dispatched<Staged<'out, 'd, M>>, Parsed<Q>>
    where
        Q: Schema,
        G: guard::Guard<A>,
    {
        let result = 'guard: {
            {
                let head = raw.owner().borrow();
                let check = guard::Head::from_parts(
                    method,
                    head.form(),
                    Some(head.path()),
                    head.authority(),
                );
                if let ControlFlow::Break(reply) = G::check::<Infallible>(check, app) {
                    break 'guard <_ as dispatch::Emit<'_, 'd, (), Infallible>>::consume(
                        reply, self,
                    );
                }
            }
            return ControlFlow::Continue(raw);
        };
        drop(raw);
        ControlFlow::Break(result.map(|output| output.0).map_err(Err))
    }
}

fn encode<'d, const EXACT: bool, B: encoded::Source<EXACT>>(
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

impl<'out, 'd, P, M, A, S, Kind> dispatch::Transaction<'_, 'd, S, Infallible, Kind>
    for Encoder<'_, 'out, 'd, P, M, A>
where
    P: rules::Policy,
    M: release::Mode,
    A: StreamSlot<S>,
{
    type Done = Output<'out, 'd, M, A::Owner>;

    fn fixed<
        Status: status::Source,
        H: field::Source<headers::Application>,
        V: Body<'d, Infallible>,
    >(
        self,
        status: Status::Value,
        fields: H,
        body: V,
    ) -> Self::Done {
        let (status, fields) = Status::fields(status, fields);
        if self.omit(status)? {
            return self.empty::<S>(fields);
        }
        self.prepare(fields, body, Boundary::End, None::<S>)
    }

    fn sized_static<
        'body: 'd,
        Status: status::Source,
        H: field::Source<headers::Application>,
        const N: usize,
    >(
        self,
        status: Status::Value,
        fields: H,
        body: &'body [u8; N],
    ) -> Self::Done {
        let (status, fields) = Status::fields(status, fields);
        let length = field::Entry::fixed_len::<N>();
        let (length, bytes): (_, &[u8]) = match self.content(status)? {
            Content::Allowed => (Some(length), body),
            Content::Suppressed => ((status != Code::RESET_CONTENT).then_some(length), &[]),
            Content::Forbidden | Content::Empty => (None, &[]),
            Content::Tunnel => (None, body),
        };
        self.prepare(
            (fields, length),
            fixed::Body::new(bytes),
            Boundary::End,
            None::<S>,
        )
    }

    fn encoded<const EXACT: bool, Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        let (status, fields) = Status::fields(status, fields);
        if self.omit(status)? {
            return self.empty::<S>(fields);
        }
        let limit = match body.try_limit() {
            Ok(limit) => limit,
            Err(error) => {
                drop(body);
                return Err(conn::Error::Size(error.into()));
            }
        };
        let payload = encode::<EXACT, _>(body, limit).map_err(conn::Error::Build)?;
        let bytes = payload.len();
        let payload = if bytes == 0 {
            drop(payload);
            None
        } else {
            Some(payload)
        };
        let Self {
            conn,
            target,
            output,
            state,
            storage,
            ..
        } = self;
        let prepared = conn.reply().prepare(target, fields)?;
        let output = prepared.defer(output, Initial::new(bytes, state), payload, Boundary::End)?;
        Ok((output, storage.insert(None)))
    }

    fn stream<Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        source: Option<S>,
    ) -> Self::Done
    where
        S: dispatch::Source<Kind>,
    {
        let (status, fields) = Status::fields(status, fields);
        let content = self.content(status)?;
        let mut digits = NumBuffer::new();
        let length = content
            .length::<S, Kind>(status, source.as_ref())
            .map(|length| field::Entry::length(length, &mut digits));
        let fields = (fields, length);
        if matches!(content, Content::Allowed | Content::Tunnel) && source.is_some() {
            self.prepare(fields, fixed::Body::new(&[]), Boundary::More, source)
        } else {
            self.empty::<S>(fields)
        }
    }
}
