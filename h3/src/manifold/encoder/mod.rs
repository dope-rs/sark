mod pending;

use pending::{Initial, Output};
pub use pending::Pending;

use crate::{conn, frame::ErrorCode, stream::Target};
use dope_quic::{
    stream::{release, send::Buffer},
    wire::stream,
};
use o3::{
    buffer::{
        hold,
        storage::{self, inline},
        write::{self, consume},
    },
    mem::slot,
};
use sark_core::{
    life::{self, mode::Disabled},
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
            Body, Content, Method, dispatch, encoded, headers,
            status::{self, Code},
        },
    },
    request::Id,
};
use std::{convert::Infallible, marker::PhantomData, mem::MaybeUninit, ops::ControlFlow};

pub struct Encoder<
    'a,
    'out,
    'd,
    P: rules::Policy = rules::RetainRaw,
    A = (),
    O: life::Mode<C, stream::Id, Retention: release::Mode> = Disabled,
    C: Copy = (),
> {
    conn: &'a mut conn::Connection<'d, P, rules::RejectPush, Plan>,
    target: Target,
    method: Method,
    output: Output<'out, 'd, O::Retention>,
    id: Option<Id<'d>>,
    storage: A,
    mode: PhantomData<(O, C)>,
}

impl<'a, 'out, 'd, P: rules::Policy> Encoder<'a, 'out, 'd, P> {
    pub(in crate::manifold) fn new<O, C: Copy>(
        conn: &'a mut conn::Connection<'d, P, rules::RejectPush, Plan>,
        target: Target,
        method: Method,
        output: slot::raw::Vacant<'out, Pending<'d, O::Retention>>,
        state: response::State,
    ) -> Encoder<'a, 'out, 'd, P, (), O, C>
    where
        O: life::Mode<C, stream::Id, Retention: release::Mode>,
    {
        Encoder {
            conn,
            target,
            method,
            output: Output::new(output, state),
            id: None,
            storage: (),
            mode: PhantomData,
        }
    }
}

impl<'a, 'out, 'd, P: rules::Policy, A, O, C: Copy> Encoder<'a, 'out, 'd, P, A, O, C>
where
    O: life::Mode<C, stream::Id, Retention: release::Mode>,
{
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

    fn empty<S, H: field::Source>(
        self,
        fields: H,
    ) -> Result<
        (
            slot::Occupied<'out, Pending<'d, O::Retention>>,
            <A as StreamSlot<S>>::Owner,
        ),
        conn::Error,
    >
    where
        A: StreamSlot<S>,
    {
        let Self {
            conn,
            target,
            mut output,
            storage,
            ..
        } = self;
        let prepared = conn.reply().prepare(target, fields)?;
        output.initial().body_bytes = 0;
        let reply = output.finish(prepared, None, Boundary::End)?;
        Ok((reply, <A as StreamSlot<S>>::insert(storage, None)))
    }

    fn prepare<S, H: field::Source, V: Body<'d, Infallible>>(
        self,
        fields: H,
        body: V,
        boundary: Boundary,
        source: Option<S>,
    ) -> Result<
        (
            slot::Occupied<'out, Pending<'d, O::Retention>>,
            <A as StreamSlot<S>>::Owner,
        ),
        conn::Error,
    >
    where
        A: StreamSlot<S>,
    {
        let bytes = body.len();
        let body = body.try_prepare().map_err(conn::Error::Response)?;
        let Self {
            conn,
            target,
            mut output,
            id,
            storage,
            ..
        } = self;
        let prepared = conn.reply().prepare(target, fields)?;
        let initial = output.initial();
        initial.body_bytes = bytes;
        if source.is_some() {
            initial.state = response::State::Streaming;
        }
        let body = V::store::<false, S, Initial<O::Retention>>(body, initial, id);
        let output = output.finish(prepared, body, boundary)?;
        Ok((output, <A as StreamSlot<S>>::insert(storage, source)))
    }
}

impl<'a, 'out, 'd, P: rules::Policy, O, C: Copy> Encoder<'a, 'out, 'd, P, (), O, C>
where
    O: life::Mode<C, stream::Id, Retention: release::Mode>,
{
    pub(in crate::manifold) fn status(
        self,
        status: Code,
    ) -> Result<slot::Occupied<'out, Pending<'d, O::Retention>>, conn::Error> {
        self.content(status)?;
        let (reply, _) = self.empty::<dispatch::Never, _>(Response::new(status, ()))?;
        Ok(reply)
    }

    pub fn consume<D, V, A>(
        self,
        id: Id<'d>,
        value: V,
        source: A,
    ) -> Result<(slot::Occupied<'out, Pending<'d, O::Retention>>, A::Owner), conn::Error>
    where
        V: dispatch::Response<'d, 'd, D, Infallible>,
        A: StreamSlot<V::Stream>,
    {
        let Self {
            conn,
            target,
            method,
            output,
            ..
        } = self;
        <V as dispatch::Response<'d, 'd, D, Infallible>>::consume(
            value,
            Encoder {
                conn,
                target,
                method,
                output,
                id: Some(id),
                storage: source,
                mode: PhantomData::<(O, C)>,
            },
        )
    }

    pub fn dispatch<R, A, B, Storage>(
        self,
        head: <<R::Request as Schema>::Head as request::Projection<R::Request>>::Data<Bytes>,
        body: B,
        app: &A,
        storage: Storage,
    ) -> Result<
        (
            slot::Occupied<'out, Pending<'d, O::Retention>>,
            Storage::Owner,
        ),
        Result<ErrorCode, conn::Error>,
    >
    where
        R: manifold::Route<A> + Invoke<'d, A, B, Infallible>,
        Storage: StreamSlot<R::Stream<'d>>,
    {
        let Self {
            conn,
            target,
            method,
            output,
            id,
            ..
        } = self;
        let writer = Encoder {
            conn,
            target,
            method,
            output,
            id,
            storage,
            mode: PhantomData::<(O, C)>,
        };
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
            let result = <_ as dispatch::Response<'_, 'd, R, Infallible>>::consume(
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
        raw: request::raw::Parsed<request::Head<Bytes, Q::Frame>, Q>,
        method: &method::Method,
        app: &A,
    ) -> ControlFlow<
        Result<slot::Occupied<'out, Pending<'d, O::Retention>>, Result<ErrorCode, conn::Error>>,
        request::raw::Parsed<request::Head<Bytes, Q::Frame>, Q>,
    >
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
                match G::check::<Infallible>(check, app) {
                    ControlFlow::Continue(()) => drop(self),
                    ControlFlow::Break(reply) => {
                        break 'guard <_ as dispatch::Response<'_, 'd, (), Infallible>>::consume(
                            reply, self,
                        );
                    }
                };
            }
            return ControlFlow::Continue(raw);
        };
        drop(raw);
        ControlFlow::Break(result.map(|(reply, _)| reply).map_err(Err))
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
        let written = encoded::write::<EXACT, _, _>(body, write::raw::Slice::new(output.as_mut()))?;
        output.commit();
        bytes.truncate(written);
        Ok(Buffer::Inline(bytes))
    } else if EXACT {
        encoded::build::<_, storage::Exact>(body, limit).map(Buffer::Complete)
    } else {
        encoded::build::<_, storage::Owned>(body, limit).map(Buffer::Allocated)
    }
}

impl<'a, 'out, 'response, 'd: 'response, P: rules::Policy, A: StreamSlot<S>, O, C: Copy, S, Kind>
    dispatch::Transaction<'response, 'd, S, Infallible, Kind> for Encoder<'a, 'out, 'd, P, A, O, C>
where
    O: life::Mode<C, stream::Id, Retention: release::Mode>,
{
    type Done = Result<
        (
            slot::Occupied<'out, Pending<'d, O::Retention>>,
            <A as StreamSlot<S>>::Owner,
        ),
        conn::Error,
    >;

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
            return self.empty::<S, _>(fields);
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
        let length = field::Entry::content_length::<N>();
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
            return self.empty::<S, _>(fields);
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
            mut output,
            storage,
            ..
        } = self;
        let prepared = conn.reply().prepare(target, fields)?;
        output.initial().body_bytes = bytes;
        if O::ENABLED && payload.is_some() {
            output.initial().linked = hold::Charge::default().into();
        }
        let output = output.finish(prepared, payload, Boundary::End)?;
        Ok((output, <A as StreamSlot<S>>::insert(storage, None)))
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
        if matches!(
            content,
            Content::Forbidden | Content::Suppressed | Content::Empty
        ) {
            return self.empty::<S, _>(fields);
        }
        let Some(source) = source else {
            return self.empty::<S, _>(fields);
        };
        if <S as dispatch::Source<Kind>>::KNOWN && matches!(content, Content::Allowed) {
            let mut digits = [MaybeUninit::uninit(); 20];
            let length = field::Entry::content_length_in(
                <S as dispatch::Source<Kind>>::length(&source),
                &mut digits,
            );
            return self.prepare(
                (fields, [length]),
                fixed::Body::new(&[]),
                Boundary::More,
                Some(source),
            );
        }
        self.prepare(fields, fixed::Body::new(&[]), Boundary::More, Some(source))
    }
}
