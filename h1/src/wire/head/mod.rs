use std::{borrow::Borrow, num::NonZero};

use o3::buffer::{bytes::window::Snapshot, storage, write::Sink as _};
use sark_core::{
    request::{
        self,
        raw::{Read, Values, Wire},
    },
    route,
};
use sark_http::{
    field::head::MAX_HEADER_LINE_BYTES,
    h1::{
        field::{self, syntax},
        head::{self, line},
    },
    request::{Layout, span::Span},
};

use crate::{
    View,
    wire::{Failure, InputError, parsing, recv, response},
};

pub use sark_ws::{server as websocket, upgrade::request::Admission as Upgrade};

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Connection {
    KeepAlive,
    Close,
}

impl Connection {
    pub const fn join(self, other: Self) -> Self {
        match (self, other) {
            (Self::KeepAlive, Self::KeepAlive) => Self::KeepAlive,
            (Self::KeepAlive | Self::Close, Self::Close) | (Self::Close, Self::KeepAlive) => {
                Self::Close
            }
        }
    }
}

impl From<Connection> for dope::manifold::network::listener::conn::write::End {
    fn from(value: Connection) -> Self {
        match value {
            Connection::KeepAlive => Self::Open,
            Connection::Close => Self::Close,
        }
    }
}

const _: () = assert!(core::mem::size_of::<Connection>() == core::mem::size_of::<bool>());

pub type Source = line::Request<Snapshot<{ recv::BODY_CAPACITY }>>;

pub struct Header<S, T, H, A, P, F> {
    pub source: S,
    pub token: T,
    pub raw: H,
    pub admission: A,
    pub canonical: head::request::Fields,
    pub flags: F,
    pub cursor: field::Cursor,
    pub params: P,
    pub method: sark_http::payload::response::Method,
}

impl<T> Header<line::Parts, T, (), (), (), ()>
where
    Values<()>: Storage<(), line::Parts, Source = line::Parts, Token = T>,
{
    pub fn read(
        &mut self,
        input: &[u8],
        base: usize,
    ) -> Result<Option<field::End>, head::Error<core::convert::Infallible, core::convert::Infallible>>
    {
        type View = Values<()>;
        let maximum = <() as head::Admission>::MAX_BYTES.min(head::MAX_BYTES);
        let prefix = &input[..input.len().min(maximum.saturating_sub(base))];
        let prefix = <View as Storage<(), line::Parts>>::append(&mut self.source, prefix)
            .map_err(head::Error::Storage)?;
        loop {
            let offset = self.cursor.next() - base;
            let unread = match prefix.get(offset..) {
                Some(bytes) => bytes,
                None => &[],
            };
            match self.cursor.read(unread).map_err(head::Error::Syntax)? {
                field::Progress::Field(line) => {
                    let wire = <View as Storage<(), line::Parts>>::field::<
                        core::convert::Infallible,
                    >(
                        &self.source, &mut self.token, prefix, base, &line
                    )?;
                    let entry = line.bind(wire).map_err(head::Error::Syntax)?;
                    self.canonical = self
                        .canonical
                        .apply(&entry, self.source.version())
                        .map_err(head::Error::Target)?;
                    <View as Storage<(), line::Parts>>::consumed(&mut self.token);
                }
                field::Progress::More => {
                    if input.len() > prefix.len() {
                        return Err(head::Error::Length {
                            len: base.saturating_add(input.len()),
                        });
                    }
                    <View as Storage<(), line::Parts>>::pending::<core::convert::Infallible>(
                        &mut self.token,
                        prefix,
                        base,
                        self.cursor.field_start(),
                    )?;
                    return Ok(None);
                }
                field::Progress::End(end) => return Ok(Some(end)),
            }
        }
    }
}

pub fn admit<E, A>(
    parts: &line::Parts,
    fields: &head::request::Fields,
    method: sark_http::payload::response::Method,
) -> Result<(sark_http::h1::framing::Admission, Layout), head::Error<E, A>> {
    let framing = fields
        .admit_target(
            parts.plan(),
            parts.version(),
            sark_http::h1::target::Policy::Require,
        )
        .map_err(head::Error::Target)?;
    fields
        .transition(method, parts.version())
        .map_err(head::Error::Method)?;
    let layout = framing
        .layout(parts.target_span(), fields.routing.host_span())
        .map_err(head::Error::Layout)?;
    if fields.message.has_other_transfer_coding() {
        return Err(head::Error::UnsupportedTransferEncoding);
    }
    Ok((framing, layout))
}

pub fn method<S: o3::buffer::raw::Source, P: Borrow<line::Parts>>(
    request: &line::Request<S, P>,
) -> sark_http::payload::response::Method {
    use sark_http::{method::Known, payload::response::Method};
    match request.matched() {
        Some(Known::Head) => Method::Head,
        Some(Known::Connect) => Method::Connect,
        Some(_) => Method::Other,
        None => Method::from_bytes(request.method()),
    }
}

pub fn fragment<'a>(
    prior: &[u8],
    input: &'a [u8],
) -> Result<&'a [u8], crate::wire::parsing::Rejection<'static>> {
    use crate::wire::parsing::Rejection;
    let end = if prior.last() == Some(&b'\r') {
        1
    } else {
        let bounded = &input[..input.len().min(head::MAX_BYTES.saturating_sub(prior.len()))];
        match sark_http::field::scan::Match::find(b'\r', bounded) {
            Some(found) => found.start() + 2,
            None => input.len(),
        }
    };
    if prior.len().saturating_add(end) > head::MAX_BYTES {
        return Err(Rejection::Close(
            sark_http::h1::codec::canned::PAYLOAD_TOO_LARGE,
        ));
    }
    Ok(&input[..end.min(input.len())])
}

pub fn extend(
    source: &mut Snapshot<{ recv::BODY_CAPACITY }>,
    fragment: &[u8],
) -> Result<bool, crate::wire::parsing::Rejection<'static>> {
    use crate::wire::parsing::Rejection;
    source
        .write_slice(fragment)
        .map_err(|cause| Rejection::Failed(Failure::Input(InputError::Storage(cause))))?;
    match source.as_ref() {
        [.., b'\r', b'\n'] => Ok(true),
        [.., b'\r', _] => Err(Rejection::Close(sark_http::h1::codec::canned::BAD_REQUEST)),
        _ => Ok(false),
    }
}

pub fn start(
    input: &[u8],
) -> Result<Snapshot<{ recv::BODY_CAPACITY }>, crate::wire::parsing::Rejection<'static>> {
    use crate::wire::parsing::Rejection;
    if input.len() > head::MAX_BYTES {
        return Err(Rejection::Close(
            sark_http::h1::codec::canned::PAYLOAD_TOO_LARGE,
        ));
    }
    line::try_partial(input)
        .map_err(|_| Rejection::Close(sark_http::h1::codec::canned::BAD_REQUEST))?;
    let capacity = match NonZero::new(input.len()) {
        Some(capacity) => capacity,
        None => NonZero::<usize>::MIN,
    };
    Snapshot::try_copy(input, capacity)
        .map_err(|cause| Rejection::Failed(Failure::Input(InputError::Storage(cause))))
}

impl Header<line::Parts, Snapshot<{ MAX_HEADER_LINE_BYTES + 2 }>, (), (), (), ()> {
    pub fn try_cold<S: o3::buffer::raw::Source, P: Borrow<line::Parts>>(
        request: &line::Request<S, P>,
    ) -> Result<Self, head::Error<core::convert::Infallible, core::convert::Infallible>> {
        if request.end() > head::MAX_BYTES {
            return Err(head::Error::Length { len: request.end() });
        }
        let parts = *request.metadata();
        let method = sark_http::payload::response::Method::from_bytes(request.method());
        let cursor = field::Cursor::after(request, 128).map_err(head::Error::Syntax)?;
        Ok(Self {
            source: parts,
            token: Default::default(),
            raw: (),
            admission: (),
            canonical: Default::default(),
            flags: (),
            cursor,
            params: (),
            method,
        })
    }
}

pub fn finish_cold(
    parts: &line::Parts,
    fields: &head::request::Fields,
    method: sark_http::payload::response::Method,
) -> Result<(), head::Error<core::convert::Infallible, core::convert::Infallible>> {
    fields
        .transition(method, parts.version())
        .map_err(head::Error::Method)?;
    fields
        .admit_parts(parts.plan(), parts.target_span(), parts.version())
        .map_err(head::Error::Target)?;
    Ok(())
}

mod sealed {
    pub trait Line {
        fn retained(&self) -> (usize, usize);
    }

    impl Line for super::Source {
        fn retained(&self) -> (usize, usize) {
            (self.as_ref().len(), 1)
        }
    }

    impl Line for super::line::Parts {
        fn retained(&self) -> (usize, usize) {
            (0, 0)
        }
    }

    pub trait Storage<L> {}
    impl<L: Line> Storage<L> for super::Wire {}
    impl<L: Line, T> Storage<L> for super::Values<T> {}
}

pub trait Storage<R: route::Schema, L>: sealed::Storage<L> + Read<R> {
    type Source: Borrow<line::Parts> + Borrow<L> + From<Source>;
    type Token: Default;
    type CaptureError: Into<storage::AllocError>;
    type Loan<'a>: Copy;
    type Owner;
    type Complete: Borrow<Self::Data<storage::Shared>>;

    /// # Safety
    /// Layout and fields describe the completed prefix of this original source.
    unsafe fn complete(
        source: <Self as Storage<R, L>>::Source,
        len: NonZero<u32>,
        layout: Layout,
        params: R::RawParams,
        raw: R::RawHeaders,
    ) -> Result<Self::Complete, o3::mem::Rejected<Self::Owner, Failure>>;

    fn capture(
        line: &line::Request<&[u8], &line::Parts>,
        capacity: NonZero<usize>,
    ) -> Result<<Self as Storage<R, L>>::Source, Self::CaptureError>;

    fn append<'a>(
        source: &mut <Self as Storage<R, L>>::Source,
        input: &'a [u8],
    ) -> Result<&'a [u8], storage::AllocError>;

    fn field<'a, E>(
        source: &'a <Self as Storage<R, L>>::Source,
        token: &'a mut Self::Token,
        input: &'a [u8],
        base: usize,
        line: &field::Line,
    ) -> Result<&'a [u8], head::Error<R::Error, E>>;

    fn pending<E>(
        token: &mut Self::Token,
        input: &[u8],
        base: usize,
        start: usize,
    ) -> Result<(), head::Error<R::Error, E>>;

    fn resume<A: head::Admission, const NEGOTIATE: bool>(
        header: &mut Header<
            <Self as Storage<R, L>>::Source,
            Self::Token,
            R::RawHeaders,
            A,
            R::RawParams,
            sark_http::field::head::Flags,
        >,
        input: &[u8],
        base: usize,
    ) -> Result<Option<field::End>, head::Error<R::Error, A::Error>> {
        let maximum = A::MAX_BYTES.min(head::MAX_BYTES);
        let prefix = &input[..input.len().min(maximum.saturating_sub(base))];
        let prefix = Self::append(&mut header.source, prefix).map_err(head::Error::Storage)?;
        loop {
            let offset = header.cursor.next() - base;
            let unread = match prefix.get(offset..) {
                Some(bytes) => bytes,
                None => &[],
            };
            match header.cursor.read(unread).map_err(head::Error::Syntax)? {
                field::Progress::Field(line) => {
                    let wire = Self::field::<A::Error>(
                        &header.source,
                        &mut header.token,
                        prefix,
                        base,
                        &line,
                    )?;
                    let entry = line.bind(wire).map_err(head::Error::Syntax)?;
                    field::apply::<R, A, NEGOTIATE>(
                        &mut header.raw,
                        &mut header.admission,
                        &mut header.canonical,
                        &mut header.flags,
                        entry,
                        Borrow::<line::Parts>::borrow(&header.source).version(),
                    )?;
                    Self::consumed(&mut header.token);
                }
                field::Progress::More => {
                    if input.len() > prefix.len() {
                        return Err(head::Error::Length {
                            len: base.saturating_add(input.len()),
                        });
                    }
                    Self::pending::<A::Error>(
                        &mut header.token,
                        prefix,
                        base,
                        header.cursor.field_start(),
                    )?;
                    return Ok(None);
                }
                field::Progress::End(end) => return Ok(Some(end)),
            }
        }
    }

    fn consumed(token: &mut Self::Token);
    fn retained(source: &<Self as Storage<R, L>>::Source, token: &Self::Token) -> (usize, usize);
    fn fresh(input: View<'_>) -> Self::Loan<'_>;
    fn loan(source: &<Self as Storage<R, L>>::Source) -> Self::Loan<'_>;

    fn retain(input: Self::Loan<'_>, len: NonZero<u32>) -> Result<Self::Owner, Failure>;

    fn retain_inline<'d>(
        input: View<'_>,
        start: usize,
        consumed: usize,
    ) -> Result<(Self::Owner, Option<o3::buffer::segments::raw::Data<'d>>), Failure>;

    fn shared(source: &storage::Shared, len: NonZero<u32>) -> Result<Self::Owner, Failure>;

    /// # Safety
    /// Layout and fields must describe this exact admitted wire input.
    unsafe fn borrowed<'a>(
        input: Self::Loan<'a>,
        len: NonZero<u32>,
        layout: Layout,
        params: R::RawParams,
        raw: R::RawHeaders,
    ) -> Result<Self::Data<&'a [u8]>, Failure>;

    /// # Safety
    /// Layout and fields must describe the exact retained wire owner.
    unsafe fn owned(
        owner: Self::Owner,
        layout: Layout,
        params: R::RawParams,
        raw: R::RawHeaders,
    ) -> Result<Self::Data<storage::Shared>, Failure>;
}

impl<R: route::Schema, L: sealed::Line> Storage<R, L> for Wire
where
    Source: Borrow<L>,
{
    type Source = Source;
    type Token = ();
    type CaptureError = storage::AllocError;
    type Loan<'a> = View<'a>;
    type Owner = storage::Shared;
    type Complete = Self::Data<storage::Shared>;

    unsafe fn complete(
        source: Source,
        len: NonZero<u32>,
        layout: Layout,
        params: R::RawParams,
        raw: R::RawHeaders,
    ) -> Result<Self::Complete, o3::mem::Rejected<storage::Shared, Failure>> {
        let owner = source
            .into_source()
            .freeze()
            .project(0..len.get() as usize)
            .map_err(|rejected| {
                let (owner, error) = rejected.into_parts();
                o3::mem::Rejected::new(owner, Failure::Input(InputError::Range(error)))
            })?;
        unsafe { request::raw::Parsed::try_bind(owner, layout, params, raw) }.map_err(|rejected| {
            let (owner, error) = rejected.into_parts();
            o3::mem::Rejected::new(owner, Failure::Bind(error))
        })
    }

    fn capture(
        line: &line::Request<&[u8], &line::Parts>,
        capacity: NonZero<usize>,
    ) -> Result<Source, storage::AllocError> {
        line.try_snapshot(capacity)
    }

    fn append<'a>(source: &mut Source, input: &'a [u8]) -> Result<&'a [u8], storage::AllocError> {
        let prefix = match head::through_end(source.as_ref(), input) {
            Some(prefix) => prefix,
            None => input,
        };
        source.write_slice(prefix)?;
        Ok(prefix)
    }

    fn field<'a, E>(
        source: &'a Source,
        _: &'a mut (),
        _: &'a [u8],
        _: usize,
        line: &field::Line,
    ) -> Result<&'a [u8], head::Error<R::Error, E>> {
        source
            .as_ref()
            .get(line.start()..line.wire_end())
            .ok_or(head::Error::Syntax(syntax::Error::Invalid))
    }

    fn pending<E>(
        _: &mut (),
        _: &[u8],
        _: usize,
        _: usize,
    ) -> Result<(), head::Error<R::Error, E>> {
        Ok(())
    }

    fn consumed(_: &mut ()) {}

    fn retained(source: &Source, _: &()) -> (usize, usize) {
        (source.as_ref().len(), 1)
    }

    fn fresh(input: View<'_>) -> View<'_> {
        input
    }

    fn loan(source: &Source) -> View<'_> {
        View::Buffered(source.view())
    }

    fn retain(input: View<'_>, len: NonZero<u32>) -> Result<storage::Shared, Failure> {
        input.try_head(len).map_err(Failure::Input)
    }

    fn retain_inline<'d>(
        input: View<'_>,
        start: usize,
        consumed: usize,
    ) -> Result<(storage::Shared, Option<o3::buffer::segments::raw::Data<'d>>), Failure> {
        use o3::buffer::{raw::Segment, resident, segments};
        let hold = input.try_retain_prefix(consumed).map_err(Failure::Input)?;
        let (head, tail) = Segment::try_split(hold, start)
            .map_err(|(error, _)| Failure::Bind(request::BindError::Retain(error)))?;
        let body = match tail {
            Some(tail) => segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(tail)),
            None => None,
        };
        Ok((head, body))
    }

    fn shared(source: &storage::Shared, len: NonZero<u32>) -> Result<storage::Shared, Failure> {
        let range = 0..len.get() as usize;
        match source.try_get(range.clone()) {
            Ok(Some(owner)) => Ok(owner),
            Ok(None) => Err(Failure::Input(InputError::Range(
                storage::range::Error::new(range, source.len()),
            ))),
            Err(error) => Err(Failure::Input(InputError::Share(error))),
        }
    }

    unsafe fn borrowed<'a>(
        input: Self::Loan<'a>,
        len: NonZero<u32>,
        layout: Layout,
        params: R::RawParams,
        raw: R::RawHeaders,
    ) -> Result<Self::Data<&'a [u8]>, Failure> {
        let wire = input
            .try_get(0..len.get() as usize)
            .map_err(|error| Failure::Input(InputError::Range(error)))?;
        // SAFETY: the caller supplied this exact admitted input and field origin.
        unsafe { request::raw::Parsed::try_bind(wire.as_slice(), layout, params, raw) }
            .map_err(|rejected| Failure::Bind(rejected.discard()))
    }

    unsafe fn owned(
        owner: storage::Shared,
        layout: Layout,
        params: R::RawParams,
        raw: R::RawHeaders,
    ) -> Result<Self::Data<storage::Shared>, Failure> {
        // SAFETY: the caller transferred the unchanged admitted head owner.
        unsafe { request::raw::Parsed::try_bind(owner, layout, params, raw) }
            .map_err(|rejected| Failure::Bind(rejected.discard()))
    }
}

impl<R, L, T, E> Storage<R, L> for Values<T>
where
    E: Into<storage::AllocError>,
    R: route::Schema<Frame = request::frame::proof::Maybe, RawParams = ()>,
    T: From<R::RawHeaders> + Copy,
    L: sealed::Line + Borrow<line::Parts> + From<Source>,
    for<'a, 'b, 'p> L:
        TryFrom<(&'a line::Request<&'b [u8], &'p line::Parts>, NonZero<usize>), Error = E>,
{
    type Source = L;
    type Token = Snapshot<{ MAX_HEADER_LINE_BYTES + 2 }>;
    type CaptureError = E;
    type Loan<'a> = ();
    type Owner = ();
    type Complete = Values<T, L>;

    unsafe fn complete(
        source: L,
        _: NonZero<u32>,
        _: Layout,
        _: (),
        raw: R::RawHeaders,
    ) -> Result<Self::Complete, o3::mem::Rejected<(), Failure>> {
        Ok(Values {
            value: <Self as Read<R>>::read::<storage::Shared>(raw),
            owner: source,
        })
    }

    fn capture(line: &line::Request<&[u8], &line::Parts>, _: NonZero<usize>) -> Result<L, E> {
        L::try_from((line, NonZero::<usize>::MIN))
    }

    fn append<'a>(_: &mut L, input: &'a [u8]) -> Result<&'a [u8], storage::AllocError> {
        Ok(input)
    }

    fn field<'a, A>(
        _: &'a L,
        token: &'a mut Self::Token,
        input: &'a [u8],
        base: usize,
        line: &field::Line,
    ) -> Result<&'a [u8], head::Error<R::Error, A>> {
        let end = line
            .wire_end()
            .checked_sub(base)
            .ok_or(head::Error::Syntax(syntax::Error::Invalid))?;
        if line.start() < base {
            let suffix = input
                .get(..end)
                .ok_or(head::Error::Syntax(syntax::Error::Invalid))?;
            token.write_slice(suffix).map_err(head::Error::Storage)?;
            Ok(<Self::Token as AsRef<[u8]>>::as_ref(token))
        } else {
            let start = line.start() - base;
            input
                .get(start..end)
                .ok_or(head::Error::Syntax(syntax::Error::Invalid))
        }
    }

    fn pending<A>(
        token: &mut Self::Token,
        input: &[u8],
        base: usize,
        start: usize,
    ) -> Result<(), head::Error<R::Error, A>> {
        let offset = start.saturating_sub(base);
        let suffix = input
            .get(offset..)
            .ok_or(head::Error::Syntax(syntax::Error::Invalid))?;
        token.write_slice(suffix).map_err(head::Error::Storage)
    }

    fn consumed(token: &mut Self::Token) {
        token.clear();
    }

    fn retained(source: &L, token: &Self::Token) -> (usize, usize) {
        let (bytes, chunks) = sealed::Line::retained(source);
        let pending = token.as_ref().len();
        (bytes + pending, chunks + usize::from(pending != 0))
    }

    fn fresh(_: View<'_>) {}

    fn loan(_: &L) {}

    fn retain(_: (), _: NonZero<u32>) -> Result<(), Failure> {
        Ok(())
    }

    fn retain_inline<'d>(
        input: View<'_>,
        start: usize,
        consumed: usize,
    ) -> Result<((), Option<o3::buffer::segments::raw::Data<'d>>), Failure> {
        use o3::buffer::{resident, segments};
        let body = input
            .try_get(start..consumed)
            .map_err(|error| Failure::Input(InputError::Range(error)))?
            .try_retain()
            .map_err(Failure::Input)?;
        let body = segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(body));
        Ok(((), body))
    }

    fn shared(_: &storage::Shared, _: NonZero<u32>) -> Result<(), Failure> {
        Ok(())
    }

    unsafe fn borrowed<'a>(
        _: Self::Loan<'a>,
        _: NonZero<u32>,
        _: Layout,
        _: (),
        raw: R::RawHeaders,
    ) -> Result<Self::Data<&'a [u8]>, Failure> {
        Ok(<Self as Read<R>>::read::<&'a [u8]>(raw))
    }

    unsafe fn owned(_: (), _: Layout, _: (), raw: R::RawHeaders) -> Result<T, Failure> {
        Ok(<Self as Read<R>>::read::<storage::Shared>(raw))
    }
}

/// # Safety
/// The origin and cookie spans come from admission of this unchanged full head.
pub unsafe fn open_upgrade<U: websocket::Upgrade>(
    session: &U,
    out: o3::buffer::write::raw::Slice<'_, &mut usize>,
    admitted: ([u8; 28], Option<Span>, Option<Span>),
    wire: &[u8],
    target: &[u8],
    authority: Option<&[u8]>,
) -> Result<(), parsing::Rejection<'static>> {
    use websocket::app::Sink;
    let (accept, origin, cookie) = admitted;
    let handler = session.handler();
    if let Err(error) = websocket::Response::upgrade_into(out, &accept) {
        handler.failed(websocket::Error::Capacity(error));
        return Err(parsing::Rejection::Failed(Failure::Output(
            response::Error::ValueCapacity(error).into(),
        )));
    }
    let (Some(authority), Ok(target)) = (authority, core::str::from_utf8(target)) else {
        return Err(parsing::Rejection::Failed(Failure::BadRequest));
    };
    let Ok(authority) = core::str::from_utf8(authority) else {
        return Err(parsing::Rejection::Failed(Failure::BadRequest));
    };
    let origin = match origin {
        None => None,
        Some(span) => {
            // SAFETY: admission recorded this span in the unchanged full head.
            Some(unsafe {
                core::slice::from_raw_parts(wire.as_ptr().add(span.start()), span.len())
            })
        }
    };
    let cookie = match cookie {
        None => None,
        Some(span) => {
            // SAFETY: admission recorded this span in the unchanged full head.
            Some(unsafe {
                core::slice::from_raw_parts(wire.as_ptr().add(span.start()), span.len())
            })
        }
    };
    if let Err(error) = handler.opening(websocket::Opening {
        authority,
        target,
        origin,
        cookie,
    }) {
        handler.failed(error);
        return Err(parsing::Rejection::Close(
            sark_http::payload::fixed::Body::new(websocket::Response::FORBIDDEN),
        ));
    }
    Ok(())
}
