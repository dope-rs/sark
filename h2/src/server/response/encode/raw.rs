use crate::{
    ServerRole,
    conn::{self, event, machine, machine::streams, outputs::headers::Encoded},
    server::response::{self, Head},
    stream,
};
use o3::buffer::{hold, resident, segments, storage, write};
use sark_core::{
    life::{self, session},
    manifold::{
        stream::Boundary,
        task::response::{State, StreamSlot},
    },
};
use sark_http::{
    field::{self, metadata::section::rules},
    payload::{
        fixed, owned,
        response::{
            Body, Content, Destination, dispatch, encoded, headers,
            status::{self, Code},
        },
    },
    request,
};
use std::{convert::Infallible, marker::PhantomData, mem::MaybeUninit, ptr::NonNull};

type Native<'a, 'd, F, B, E> = (
    &'a mut machine::Connection<'d, ServerRole, F, B, rules::RejectPush, E>,
    stream::Key,
);
type Writer<'a, 'd, F, B, E, P = stream::Key> =
    streams::Writer<'a, 'd, ServerRole, F, B, rules::RejectPush, E, P>;

#[doc(hidden)]
pub struct Encoder<'head, 'd, W, M, A, C, const READY: bool = false> {
    native: W,
    target: &'head mut Head<'d>,
    id: Option<request::Id<'d>>,
    storage: A,
    mode: PhantomData<(M, C)>,
}

impl<'head, 'd, W, M, A, C, const READY: bool> Encoder<'head, 'd, W, M, A, C, READY> {
    /// # Safety
    /// The original native head has initialized Empty pending storage.
    /// READY preserves the same connection's prior idle-header admission.
    pub unsafe fn new(
        native: W,
        target: &'head mut Head<'d>,
        id: Option<request::Id<'d>>,
        storage: A,
    ) -> Self {
        Self {
            native,
            target,
            id,
            storage,
            mode: PhantomData,
        }
    }
}

impl<'connection, 'head, 'd, F, B, E, M, A, C, const READY: bool>
    Encoder<'head, 'd, Native<'connection, 'd, F, B, E>, M, A, C, READY>
where
    F: rules::Policy,
    B: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    E: event::Evidence,
    C: Copy,
    M: life::Mode<C, stream::Key>,
{
    fn writer(
        native: Native<'connection, 'd, F, B, E>,
        status: Code,
    ) -> Result<Writer<'connection, 'd, F, B, E>, conn::Error> {
        if status.is_info() {
            return Err(conn::Error::Informational(status));
        }
        if READY {
            streams::Writer::new(native.0, native.1)
        } else {
            native.try_into()
        }
    }

    fn prepare<S, H, V>(
        native: Writer<'connection, 'd, F, B, E>,
        target: &mut Head<'d>,
        id: Option<request::Id<'d>>,
        storage: A,
        fields: H,
        value: V,
        end: Boundary,
        source: Option<S>,
    ) -> Result<
        (Writer<'connection, 'd, F, B, E, NonNull<Encoded>>, A::Owner),
        (Writer<'connection, 'd, F, B, E>, conn::Error),
    >
    where
        H: field::Source,
        V: Body<'d, Infallible>,
        A: StreamSlot<S>,
    {
        let boundary = if value.is_empty() {
            end
        } else {
            Boundary::More
        };
        let native = native.prepare(fields, boundary)?;
        if source.is_some() {
            target.state = State::Streaming;
        }
        let value = match <V as Body<'d, Infallible>>::try_prepare(value) {
            Ok(value) => value,
            Err(error) => return Err((native.discard(), conn::Error::Response(error))),
        };
        if let Err(error) = <V as Body<'d, Infallible>>::store::<false, S, Self>(value, target, id)
        {
            return Err((native.discard(), error));
        }
        Ok((native, storage.insert(source)))
    }
}

impl<'connection, 'head, 'response, 'd: 'response, F, B, E, M, A, C, S, Kind, const READY: bool>
    dispatch::Transaction<'response, 'd, S, Infallible, Kind>
    for Encoder<'head, 'd, Native<'connection, 'd, F, B, E>, M, A, C, READY>
where
    F: rules::Policy,
    B: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    E: event::Evidence,
    C: Copy,
    M: life::Mode<C, stream::Key>,
    A: StreamSlot<S>,
{
    type Done = Result<
        Result<
            (Writer<'connection, 'd, F, B, E, NonNull<Encoded>>, A::Owner),
            (Writer<'connection, 'd, F, B, E>, conn::Error),
        >,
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
        let Self {
            native,
            target,
            id,
            storage,
            ..
        } = self;
        let mut native = Self::writer(native, status)?;
        match native
            .method()
            .map(|method| Content::new(method, status.as_u16()))
        {
            Ok(Content::Forbidden | Content::Suppressed | Content::Empty) => Ok(Self::prepare(
                native,
                target,
                id,
                storage,
                fields,
                fixed::Body::new(&[]),
                Boundary::End,
                None::<S>,
            )),
            Ok(Content::Allowed | Content::Tunnel) => Ok(Self::prepare(
                native,
                target,
                id,
                storage,
                fields,
                body,
                Boundary::End,
                None::<S>,
            )),
            Err(error) => Ok(Err((native, error))),
        }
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
        let Self {
            native,
            target,
            id,
            storage,
            ..
        } = self;
        let mut native = Self::writer(native, status)?;
        let length = field::Entry::content_length::<N>();
        let (length, bytes): (_, &[u8]) = match native
            .method()
            .map(|method| Content::new(method, status.as_u16()))
        {
            Ok(Content::Allowed) => (Some(length), body),
            Ok(Content::Suppressed) => ((status != Code::RESET_CONTENT).then_some(length), &[]),
            Ok(Content::Forbidden | Content::Empty) => (None, &[]),
            Ok(Content::Tunnel) => (None, body),
            Err(error) => return Ok(Err((native, error))),
        };
        Ok(Self::prepare(
            native,
            target,
            id,
            storage,
            (fields, length),
            fixed::Body::new(bytes),
            Boundary::End,
            None::<S>,
        ))
    }

    fn encoded<const EXACT: bool, Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        let (status, fields) = Status::fields(status, fields);
        let Self {
            native,
            target,
            id,
            storage,
            ..
        } = self;
        let mut native = Self::writer(native, status)?;
        match native
            .method()
            .map(|method| Content::new(method, status.as_u16()))
        {
            Ok(Content::Forbidden | Content::Suppressed | Content::Empty) => {
                return Ok(Self::prepare(
                    native,
                    target,
                    id,
                    storage,
                    fields,
                    fixed::Body::new(&[]),
                    Boundary::End,
                    None::<S>,
                ));
            }
            Ok(Content::Allowed | Content::Tunnel) => {}
            Err(error) => return Ok(Err((native, error))),
        }
        let limit = match body.try_limit() {
            Ok(limit) => limit,
            Err(error) => {
                drop(body);
                return Ok(Err((native, conn::Error::Size(error.into()))));
            }
        };
        'inline: {
            let bytes = unsafe { target.pending.spare() };
            let dest = match write::raw::Slice::uninit(bytes).try_limit(limit, 0) {
                Ok(dest) => dest,
                Err(_) => break 'inline,
            };
            let extent = match encoded::write::<EXACT, _, _>(body, dest) {
                Ok(extent) => extent,
                Err(error) => return Ok(Err((native, conn::Error::Build(error)))),
            };
            let boundary = if extent == 0 {
                Boundary::End
            } else {
                Boundary::More
            };
            let native = match native.prepare(fields, boundary) {
                Ok(native) => native,
                Err(error) => return Ok(Err(error)),
            };
            unsafe { target.pending.commit(extent) };
            return Ok(Ok((native, storage.insert(None))));
        }
        let body = if EXACT {
            match encoded::build::<_, storage::Exact>(body, limit) {
                Ok(body) => body.into_shared(),
                Err(error) => return Ok(Err((native, conn::Error::Build(error)))),
            }
        } else {
            match encoded::build::<_, storage::Owned>(body, limit) {
                Ok(body) => body.freeze(),
                Err(error) => return Ok(Err((native, conn::Error::Build(error)))),
            }
        };
        match storage::NonEmpty::try_new(body) {
            Ok(body) => {
                let native = match native.prepare(fields, Boundary::More) {
                    Ok(native) => native,
                    Err(error) => return Ok(Err(error)),
                };
                target.pending = response::raw::Pending::single(body.into());
                Ok(Ok((native, storage.insert(None))))
            }
            Err(body) => {
                let native = match native.prepare(fields, Boundary::End) {
                    Ok(native) => native,
                    Err(error) => return Ok(Err(error)),
                };
                drop(body);
                Ok(Ok((native, storage.insert(None))))
            }
        }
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
        let Self {
            native,
            target,
            id,
            storage,
            ..
        } = self;
        let mut native = Self::writer(native, status)?;
        let content = match native
            .method()
            .map(|method| Content::new(method, status.as_u16()))
        {
            Ok(Content::Forbidden | Content::Suppressed | Content::Empty) => {
                return Ok(Self::prepare(
                    native,
                    target,
                    id,
                    storage,
                    fields,
                    fixed::Body::new(&[]),
                    Boundary::End,
                    None::<S>,
                ));
            }
            Ok(content @ (Content::Allowed | Content::Tunnel)) => content,
            Err(error) => return Ok(Err((native, error))),
        };
        let Some(source) = source else {
            return Ok(Self::prepare(
                native,
                target,
                id,
                storage,
                fields,
                fixed::Body::new(&[]),
                Boundary::End,
                None::<S>,
            ));
        };
        if <S as dispatch::Source<Kind>>::KNOWN && matches!(content, Content::Allowed) {
            let mut digits = [MaybeUninit::uninit(); 20];
            let length = field::Entry::content_length_in(
                <S as dispatch::Source<Kind>>::length(&source),
                &mut digits,
            );
            return Ok(Self::prepare(
                native,
                target,
                id,
                storage,
                (fields, [length]),
                fixed::Body::new(&[]),
                Boundary::More,
                Some(source),
            ));
        }
        Ok(Self::prepare(
            native,
            target,
            id,
            storage,
            fields,
            fixed::Body::new(&[]),
            Boundary::More,
            Some(source),
        ))
    }
}

impl<'place, 'head, 'd: 'place, W, M, A, C: Copy, S, const READY: bool>
    Destination<'place, 'd, S, Infallible> for Encoder<'head, 'd, W, M, A, C, READY>
where
    M: life::Mode<C, stream::Key>,
{
    type Place = &'place mut Head<'d>;
    type Stored = Result<(), conn::Error>;

    fn empty(_: Self::Place) -> Self::Stored {
        Ok(())
    }

    fn owned(head: Self::Place, body: storage::NonEmpty<Vec<u8>>) -> Self::Stored {
        let body = storage::NonEmpty::<storage::Shared>::try_from(body)
            .map_err(storage::AllocError::Exhausted)
            .map_err(owned::Error::Storage)
            .map_err(conn::Error::Response)?;
        head.pending = response::raw::Pending::single(body.into());
        Ok(())
    }

    fn allocated(head: Self::Place, body: storage::NonEmpty<storage::Owned>) -> Self::Stored {
        if M::ENABLED {
            head.linked = hold::Charge::default();
        }
        head.pending =
            response::raw::Pending::single(storage::NonEmpty::<storage::Shared>::from(body).into());
        Ok(())
    }

    fn shared<const COPIED: bool>(
        head: Self::Place,
        body: storage::NonEmpty<storage::Shared>,
    ) -> Self::Stored {
        if COPIED {
            head.copied = true;
        } else if M::ENABLED {
            head.linked = hold::Charge::default();
        }
        head.pending = response::raw::Pending::single(body.into());
        Ok(())
    }

    fn retained<const INPUT: bool>(
        head: Self::Place,
        body: segments::raw::Data<'d, (), Infallible>,
    ) -> Self::Stored {
        if M::ENABLED {
            head.linked = if INPUT {
                body.charge()
            } else {
                hold::Charge::default()
            };
        }
        head.pending = response::raw::Pending::Retained(body);
        Ok(())
    }

    fn fixed<const DEFERRED: bool>(
        head: Self::Place,
        body: storage::NonEmpty<&'d [u8]>,
    ) -> Self::Stored {
        head.pending = response::raw::Pending::single(body.into());
        Ok(())
    }
}
