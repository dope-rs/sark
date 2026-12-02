use std::{convert::Infallible, marker::PhantomData, mem::MaybeUninit};

use o3::buffer::{hold, resident, storage, write};
use sark_core::{
    life,
    manifold::{
        stream::Boundary,
        task::response::{State, StreamSlot},
    },
};
use sark_http::{
    field::{self, Response, metadata::section::rules},
    payload::{
        fixed, owned,
        response::{
            Body, Content, dispatch, encoded, headers,
            status::{self, Code},
        },
    },
};

use crate::{
    conn::{self, event, machine},
    stream,
};

mod head;
mod pending;
pub mod raw;

pub use head::{Count, Head};
pub use pending::Pending;

#[doc(hidden)]
pub struct Encoder<'head, 'd, W, M, A, C, const READY: bool = false> {
    native: W,
    target: &'head mut Head<'d>,
    id: Option<sark_http::request::Id<'d>>,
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
        id: Option<sark_http::request::Id<'d>>,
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
    Encoder<
        'head,
        'd,
        (
            &'connection mut machine::Connection<'d, crate::ServerRole, F, B, rules::RejectPush, E>,
            stream::Key,
        ),
        M,
        A,
        C,
        READY,
    >
where
    F: rules::Policy,
    B: life::session::Storage + Into<storage::Shared<resident::State<'d>>>,
    E: event::Evidence,
{
    fn for_status(
        self,
        status: Code,
    ) -> Result<
        Encoder<
            'head,
            'd,
            machine::streams::Writer<
                'connection,
                'd,
                crate::ServerRole,
                F,
                B,
                rules::RejectPush,
                E,
            >,
            M,
            A,
            C,
            READY,
        >,
        conn::Error,
    > {
        if status.is_info() {
            return Err(conn::Error::Informational(status));
        }
        let Self {
            native,
            target,
            id,
            storage,
            mode,
        } = self;
        Ok(Encoder {
            native: if READY {
                machine::streams::Writer::new(native.0, native.1)?
            } else {
                native.try_into()?
            },
            target,
            id,
            storage,
            mode,
        })
    }
}

impl<'connection, 'head, 'd, F, B, E, M, A, C, const READY: bool>
    Encoder<
        'head,
        'd,
        machine::streams::Writer<'connection, 'd, crate::ServerRole, F, B, rules::RejectPush, E>,
        M,
        A,
        C,
        READY,
    >
where
    F: rules::Policy,
    B: life::session::Storage + Into<storage::Shared<resident::State<'d>>>,
    E: event::Evidence,
    C: Copy,
    M: life::Mode<C, stream::Key>,
{
    fn content(&mut self, status: Code) -> Result<Content, conn::Error> {
        Ok(Content::new(self.native.method()?, status.as_u16()))
    }

    fn empty<S, H: field::Source<headers::Application>>(
        self,
        status: Code,
        fields: H,
    ) -> Result<
        (
            machine::streams::PreparedWriter<
                'connection,
                'd,
                crate::ServerRole,
                F,
                B,
                rules::RejectPush,
                E,
            >,
            A::Owner,
        ),
        (
            machine::streams::Writer<
                'connection,
                'd,
                crate::ServerRole,
                F,
                B,
                rules::RejectPush,
                E,
            >,
            conn::Error,
        ),
    >
    where
        A: StreamSlot<S>,
    {
        self.prepare(
            Response::new(status, fields),
            fixed::Body::new(&[]),
            Boundary::End,
            None,
        )
    }

    fn prepare<S, H, V>(
        self,
        fields: H,
        value: V,
        end: Boundary,
        source: Option<S>,
    ) -> Result<
        (
            machine::streams::PreparedWriter<
                'connection,
                'd,
                crate::ServerRole,
                F,
                B,
                rules::RejectPush,
                E,
            >,
            A::Owner,
        ),
        (
            machine::streams::Writer<
                'connection,
                'd,
                crate::ServerRole,
                F,
                B,
                rules::RejectPush,
                E,
            >,
            conn::Error,
        ),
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
        let Self {
            native,
            target,
            id,
            storage,
            ..
        } = self;
        let native = native.prepare(fields, boundary)?;
        if source.is_some() {
            target.state = State::Streaming;
        }
        let value = match <V as Body<'d, Infallible>>::try_prepare(value) {
            Ok(value) => value,
            Err(error) => {
                return Err((native.discard(), conn::Error::Response(error)));
            }
        };
        if let Err(error) = <V as Body<'d, Infallible>>::store::<false, S, Self>(value, target, id)
        {
            return Err((native.discard(), error));
        }
        Ok((native, <A as StreamSlot<S>>::insert(storage, source)))
    }
}

impl<'connection, 'head, 'response, 'd: 'response, F, B, E, M, A, C, S, Kind, const READY: bool>
    dispatch::Transaction<'response, 'd, S, Infallible, Kind>
    for Encoder<
        'head,
        'd,
        (
            &'connection mut machine::Connection<'d, crate::ServerRole, F, B, rules::RejectPush, E>,
            stream::Key,
        ),
        M,
        A,
        C,
        READY,
    >
where
    F: rules::Policy,
    B: life::session::Storage + Into<storage::Shared<resident::State<'d>>>,
    E: event::Evidence,
    C: Copy,
    M: life::Mode<C, stream::Key>,
    A: StreamSlot<S>,
{
    type Done = Result<
        Result<
            (
                machine::streams::PreparedWriter<
                    'connection,
                    'd,
                    crate::ServerRole,
                    F,
                    B,
                    rules::RejectPush,
                    E,
                >,
                A::Owner,
            ),
            (
                machine::streams::Writer<
                    'connection,
                    'd,
                    crate::ServerRole,
                    F,
                    B,
                    rules::RejectPush,
                    E,
                >,
                conn::Error,
            ),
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
        let status = Status::code(status);
        let mut writer = self.for_status(status)?;
        match writer.content(status) {
            Ok(Content::Forbidden | Content::Suppressed | Content::Empty) => {
                Ok(writer.empty::<S, _>(status, fields))
            }
            Ok(Content::Allowed | Content::Tunnel) => Ok(writer.prepare(
                Response::new(status, fields),
                body,
                Boundary::End,
                None::<S>,
            )),
            Err(error) => Ok(Err((writer.native, error))),
        }
    }

    fn statics<'body: 'd, Status: status::Source, H: field::Source<headers::Application>>(
        self,
        status: Status::Value,
        fields: H,
        body: fixed::Body<'body>,
    ) -> Self::Done {
        <Self as dispatch::Transaction<'response, 'd, S, Infallible, Kind>>::fixed::<Status, _, _>(
            self, status, fields, body,
        )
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
        let status = Status::code(status);
        let mut writer = self.for_status(status)?;
        let length = field::Entry::content_length::<N>();
        let (length, bytes): (_, &[u8]) = match writer.content(status) {
            Ok(Content::Allowed) => (Some(length), body),
            Ok(Content::Suppressed) => ((status != Code::RESET_CONTENT).then_some(length), &[]),
            Ok(Content::Forbidden | Content::Empty) => (None, &[]),
            Ok(Content::Tunnel) => (None, body),
            Err(error) => return Ok(Err((writer.native, error))),
        };
        Ok(writer.prepare(
            (Response::new(status, fields), length),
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
        let status = Status::code(status);
        let mut writer = self.for_status(status)?;
        match writer.content(status) {
            Ok(Content::Forbidden | Content::Suppressed | Content::Empty) => {
                return Ok(writer.empty::<S, _>(status, fields));
            }
            Ok(Content::Allowed | Content::Tunnel) => {}
            Err(error) => return Ok(Err((writer.native, error))),
        }
        let limit = match body.try_limit() {
            Ok(limit) => limit,
            Err(error) => {
                drop(body);
                return Ok(Err((writer.native, conn::Error::Size(error.into()))));
            }
        };
        'inline: {
            let bytes = unsafe { raw::inline_bytes(&mut writer.target.pending) };
            let target = match write::raw::Slice::uninit(bytes).try_limit(limit, 0) {
                Ok(target) => target,
                Err(_) => break 'inline,
            };
            let extent = match encoded::write::<EXACT, _, _>(body, target) {
                Ok(extent) => extent,
                Err(error) => return Ok(Err((writer.native, conn::Error::Build(error)))),
            };
            let boundary = if extent == 0 {
                Boundary::End
            } else {
                Boundary::More
            };
            let Encoder {
                native,
                target,
                storage,
                ..
            } = writer;
            let native = match native.prepare(Response::new(status, fields), boundary) {
                Ok(native) => native,
                Err(error) => return Ok(Err(error)),
            };
            unsafe { raw::commit_inline(&mut target.pending, extent) };
            return Ok(Ok((native, <A as StreamSlot<S>>::insert(storage, None))));
        }
        let body = if EXACT {
            match encoded::build::<_, storage::Exact>(body, limit) {
                Ok(body) => body.into_shared(),
                Err(error) => return Ok(Err((writer.native, conn::Error::Build(error)))),
            }
        } else {
            match encoded::build::<_, storage::Owned>(body, limit) {
                Ok(body) => body.freeze(),
                Err(error) => return Ok(Err((writer.native, conn::Error::Build(error)))),
            }
        };
        match storage::NonEmpty::try_new(body) {
            Ok(body) => {
                let Encoder {
                    native,
                    target,
                    storage,
                    ..
                } = writer;
                let native = match native.prepare(Response::new(status, fields), Boundary::More) {
                    Ok(native) => native,
                    Err(error) => return Ok(Err(error)),
                };
                target.pending =
                    Pending::Retained(o3::buffer::segments::raw::Data::from(storage::NonEmpty::<
                        storage::Shared<resident::State<'d>>,
                    >::from(
                        body
                    )));
                Ok(Ok((native, <A as StreamSlot<S>>::insert(storage, None))))
            }
            Err(body) => {
                let Encoder {
                    native, storage, ..
                } = writer;
                let native = match native.prepare(Response::new(status, fields), Boundary::End) {
                    Ok(native) => native,
                    Err(error) => return Ok(Err(error)),
                };
                drop(body);
                Ok(Ok((native, <A as StreamSlot<S>>::insert(storage, None))))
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
        let status = Status::code(status);
        let mut writer = self.for_status(status)?;
        let content = match writer.content(status) {
            Ok(Content::Forbidden | Content::Suppressed | Content::Empty) => {
                return Ok(writer.empty::<S, _>(status, fields));
            }
            Ok(content @ (Content::Allowed | Content::Tunnel)) => content,
            Err(error) => return Ok(Err((writer.native, error))),
        };
        let Some(source) = source else {
            return Ok(writer.empty::<S, _>(status, fields));
        };
        if <S as dispatch::Source<Kind>>::KNOWN && matches!(content, Content::Allowed) {
            let mut digits = [MaybeUninit::uninit(); 20];
            let length = field::Entry::content_length_in(
                <S as dispatch::Source<Kind>>::length(&source),
                &mut digits,
            );
            return Ok(writer.prepare(
                (Response::new(status, fields), [length]),
                fixed::Body::new(&[]),
                Boundary::More,
                Some(source),
            ));
        }
        Ok(writer.prepare(
            Response::new(status, fields),
            fixed::Body::new(&[]),
            Boundary::More,
            Some(source),
        ))
    }
}

impl<'place, 'head, 'd: 'place, W, M, A, C: Copy, S, const READY: bool>
    sark_http::payload::response::Destination<'place, 'd, S, std::convert::Infallible>
    for Encoder<'head, 'd, W, M, A, C, READY>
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
        head.pending =
            Pending::Retained(o3::buffer::segments::raw::Data::from(storage::NonEmpty::<
                storage::Shared<resident::State<'d>>,
            >::from(
                body
            )));
        Ok(())
    }

    fn allocated(head: Self::Place, body: storage::NonEmpty<storage::Owned>) -> Self::Stored {
        if M::ENABLED {
            head.linked = hold::Charge::default();
        }
        head.pending =
            Pending::Retained(o3::buffer::segments::raw::Data::from(storage::NonEmpty::<
                storage::Shared<resident::State<'d>>,
            >::from(
                storage::NonEmpty::<storage::Shared>::from(body),
            )));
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
        head.pending =
            Pending::Retained(o3::buffer::segments::raw::Data::from(storage::NonEmpty::<
                storage::Shared<resident::State<'d>>,
            >::from(
                body
            )));
        Ok(())
    }

    fn retained<const INPUT: bool>(
        head: Self::Place,
        body: o3::buffer::segments::raw::Data<'d, (), std::convert::Infallible>,
    ) -> Self::Stored {
        if M::ENABLED {
            head.linked = if INPUT {
                body.charge()
            } else {
                hold::Charge::default()
            };
        }
        head.pending = Pending::Retained(body);
        Ok(())
    }

    fn fixed<const DEFERRED: bool>(
        head: Self::Place,
        body: storage::NonEmpty<&'d [u8]>,
    ) -> Self::Stored {
        head.pending =
            Pending::Retained(o3::buffer::segments::raw::Data::from(storage::NonEmpty::<
                storage::Shared<resident::State<'d>>,
            >::from(
                body
            )));
        Ok(())
    }
}
