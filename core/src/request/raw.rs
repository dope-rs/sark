use std::{convert::Infallible, mem, ops};

use o3::{
    buffer::{pool, storage},
    mem::Rejected,
};
use sark_http::{
    field::{
        head::Name,
        metadata::{
            block::Form,
            map::record,
            packed,
            section::storage::{Block, Bytes, Iter, Tag},
        },
    },
    request,
    request::{
        Bound, Error, Fields, Id, Layout, Slot, Source, Target,
        query::{Entries, Syntax},
        span::Span,
    },
};

use crate::{
    decode::FieldError,
    request::{BindError, Literal, Location, Parts, Projection, Route, Values, Wire, frame::proof},
    route::{self, Schema, field::query},
};

/// A validated head over immutable wire storage.
pub struct Head<O, P = proof::Maybe> {
    pub(super) owner: O,
    pub(super) target: Location<P>,
}

const _: () = {
    assert!(mem::size_of::<Head<&'static [u8]>>() == 5 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Head<&'static [u8]>>>() == mem::size_of::<Head<&[u8]>>());
    assert!(
        mem::size_of::<Head<&'static [u8], proof::Peer>>() <= mem::size_of::<Head<&'static [u8]>>()
    );
    assert!(!mem::needs_drop::<Head<&'static [u8]>>());
};

impl<O: Source, P: proof::Proof> Head<O, P> {
    pub fn bind(owner: O, layout: request::Layout) -> Result<Self, BindError> {
        Self::try_bound(Bound::try_bind(owner, layout).map_err(BindError::Layout)?)
    }

    pub fn try_bound(bound: Bound<O>) -> Result<Self, BindError> {
        let (owner, layout) = bound.into_parts();
        Ok(Self {
            owner,
            target: Location::try_from(layout).map_err(BindError::Layout)?,
        })
    }

    pub fn borrow(&self) -> Head<&[u8], P> {
        Head {
            owner: self.owner.as_ref(),
            target: self.target,
        }
    }
}

impl<O: Source, P> AsRef<[u8]> for Head<O, P> {
    fn as_ref(&self) -> &[u8] {
        self.owner.as_ref()
    }
}

impl<O, P> Head<O, P> {
    pub const fn form(&self) -> request::Form {
        self.target.form
    }

    pub fn into_owner(self) -> O {
        self.owner
    }

    pub const fn owner(&self) -> &O {
        &self.owner
    }
}

impl<O> Head<O, proof::Peer> {
    pub(in crate::request) const fn peer(&self) -> Span {
        self.target.peer.get()
    }
}

impl<P, const PREFIX: usize> From<Head<packed::Decoded<pool::Span, PREFIX>, P>> for Head<Bytes, P> {
    fn from(head: Head<packed::Decoded<pool::Span, PREFIX>, P>) -> Self {
        Self {
            owner: head.owner.into_bytes(),
            target: head.target,
        }
    }
}

impl<P, const PREFIX: usize> From<Head<packed::Decoded<pool::Span, PREFIX>, P>>
    for Head<packed::Decoded<Bytes, PREFIX>, P>
{
    fn from(head: Head<packed::Decoded<pool::Span, PREFIX>, P>) -> Self {
        Self {
            owner: head.owner.freeze(),
            target: head.target,
        }
    }
}

impl<P: proof::Proof> Head<Bytes, P> {
    pub fn retain(self) -> Head<storage::Shared, P> {
        Head {
            owner: self.owner.into(),
            target: self.target,
        }
    }
}

impl<'a, P> Head<&'a [u8], P> {
    pub fn path(&self) -> &'a [u8] {
        match self.target.route {
            Route::Frame(span) => {
                // SAFETY: the retained owner's admission checked this route.
                unsafe { self.owner.get_unchecked(span.start()..span.end()) }
            }
            Route::Literal(Literal::Root) => b"/",
            Route::Literal(Literal::Star) => b"*",
        }
    }
}

impl<'a, P: proof::Proof> Head<&'a [u8], P> {
    pub fn authority(&self) -> Option<&'a [u8]> {
        let span = self.target.peer.span()?;
        // SAFETY: the authority proof belongs to this retained owner.
        Some(unsafe { self.owner.get_unchecked(span.start()..span.end()) })
    }
}

fn assign<R: Fields>(
    headers: &mut R::RawHeaders,
    slot: R::Header,
    start: usize,
    value: &[u8],
) -> Result<(), FieldError<R::Error>> {
    let span = Span::checked(start, value.len()).map_err(FieldError::Span)?;
    R::set(headers, slot, value, span, None).map_err(FieldError::Schema)
}

fn query<R: Schema, const QUERY: bool>(
    headers: &mut R::RawHeaders,
    form: Form,
    target: &Entries<'_, true>,
    path_end: usize,
) -> Result<(), R::Error> {
    if QUERY
        && matches!(form, Form::Path | Form::ExtendedConnect)
        && let Some(mut entries) = target.after(path_end)
    {
        return <R::Query as query::Fields<R>>::parse(headers, &mut entries);
    }
    Ok(())
}

pub trait Bind: request::raw::Bind {
    /// # Safety
    /// `self` and all ranges must satisfy [`request::raw::Bind::try_bind`]'s native decoder,
    /// closed policy, and exact original field-range requirements.
    unsafe fn try_head<P: proof::Proof>(
        self,
        path: Option<ops::Range<usize>>,
        path_len: Option<usize>,
        pseudo: Option<ops::Range<usize>>,
        host: Option<ops::Range<usize>>,
    ) -> Result<Head<Self::Owner, P>, BindError> {
        // SAFETY: the caller preserves the exact native head and field ranges.
        let bound = unsafe { request::raw::Bind::try_bind(self, path, path_len, pseudo, host) }
            .map_err(BindError::Layout)?;
        Head::try_bound(bound)
    }
}

impl<H: request::raw::Bind> Bind for H {}

pub trait Compressed<R: route::Schema>: Projection<R> {
    type Query;
    fn query<const QUERY: bool, const WIRE: bool, P: Syntax>(
        _: Option<&mut Entries<'_, WIRE, P>>,
    ) -> Option<Self::Query> {
        None
    }
    fn resume_query<const WIRE: bool, P: Syntax>(
        input: &mut Self::Query,
        entries: &mut Entries<'_, WIRE, P>,
    );
    fn from_query(input: Self::Query) -> Result<Self::Data<Bytes>, R::Error>;
    fn query_fields(input: &Self::Query) -> Option<R::RawHeaders>;

    /// # Safety
    /// The native head admitted these field ranges, route captures and schema values.
    unsafe fn compressed<H: Bind>(
        head: H,
        path: Option<ops::Range<usize>>,
        path_len: usize,
        pseudo: Option<ops::Range<usize>>,
        host: Option<ops::Range<usize>>,
        params: R::RawParams,
        headers: R::RawHeaders,
    ) -> Result<Self::Data<Bytes>, BindError>
    where
        Head<H::Owner, R::Frame>: Into<Head<Bytes, R::Frame>>;
}

impl<R: route::Schema> Compressed<R> for Wire {
    type Query = Infallible;

    fn resume_query<const WIRE: bool, P: Syntax>(
        input: &mut Self::Query,
        _: &mut Entries<'_, WIRE, P>,
    ) {
        match *input {}
    }

    fn query_fields(input: &Self::Query) -> Option<R::RawHeaders> {
        match *input {}
    }

    fn from_query(input: Self::Query) -> Result<Self::Data<Bytes>, R::Error> {
        match input {}
    }

    unsafe fn compressed<H: Bind>(
        head: H,
        path: Option<ops::Range<usize>>,
        path_len: usize,
        pseudo: Option<ops::Range<usize>>,
        host: Option<ops::Range<usize>>,
        params: R::RawParams,
        headers: R::RawHeaders,
    ) -> Result<Self::Data<Bytes>, BindError>
    where
        Head<H::Owner, R::Frame>: Into<Head<Bytes, R::Frame>>,
    {
        // SAFETY: these ranges and fields were selected from this exact native head.
        let head = unsafe { head.try_head(path, Some(path_len), pseudo, host) }?;
        Ok(unsafe { Parsed::new(head.into(), params, headers) })
    }
}

impl<R: route::Schema<Frame = proof::Maybe, RawParams = ()>, T: From<R::RawHeaders> + Copy>
    Compressed<R> for Values<T>
{
    type Query = Result<R::RawHeaders, R::Error>;

    fn query<const QUERY: bool, const WIRE: bool, P: Syntax>(
        entries: Option<&mut Entries<'_, WIRE, P>>,
    ) -> Option<Self::Query> {
        let mut input = Ok(R::RawHeaders::default());
        if QUERY && let Some(entries) = entries {
            <Self as Compressed<R>>::resume_query(&mut input, entries);
        }
        Some(input)
    }

    fn resume_query<const WIRE: bool, P: Syntax>(
        input: &mut Self::Query,
        entries: &mut Entries<'_, WIRE, P>,
    ) {
        if let Ok(headers) = input
            && let Err(cause) = <R::Query as query::Fields<R>>::parse(headers, entries)
        {
            *input = Err(cause);
        }
    }

    fn from_query(input: Self::Query) -> Result<T, R::Error> {
        input.map(T::from)
    }

    fn query_fields(input: &Self::Query) -> Option<R::RawHeaders> {
        input.as_ref().ok().copied()
    }

    unsafe fn compressed<H: Bind>(
        head: H,
        path: Option<ops::Range<usize>>,
        _: usize,
        pseudo: Option<ops::Range<usize>>,
        _: Option<ops::Range<usize>>,
        (): (),
        headers: R::RawHeaders,
    ) -> Result<T, BindError>
    where
        Head<H::Owner, proof::Maybe>: Into<Head<Bytes, proof::Maybe>>,
    {
        let target = path
            .or(pseudo)
            .ok_or(BindError::Layout(Error::InvalidRange))?;
        Target::check_start(target.start).map_err(BindError::Layout)?;
        let values = T::from(headers);
        drop(head);
        Ok(values)
    }
}

/// A parsed schema bound to the immutable request that produced its fields.
pub struct Parsed<H, R: route::Schema> {
    owner: H,
    params: R::RawParams,
    headers: R::RawHeaders,
}

impl<O: Source, F: proof::Proof, R: route::Schema<Frame = F>> Parsed<Head<O, F>, R> {
    /// # Safety
    /// `layout` must be valid for the exact bytes retained by `owner`, and both field sets must be produced by `R` from those bytes.
    /// Replacing the owner must preserve the complete head bytes and their offsets.
    pub unsafe fn try_bind(
        owner: O,
        layout: Layout,
        params: R::RawParams,
        headers: R::RawHeaders,
    ) -> Result<Self, Rejected<O, BindError>> {
        let target = match Location::try_from(layout) {
            Ok(target) => target,
            Err(error) => return Err(Rejected::new(owner, BindError::Layout(error))),
        };
        Ok(Self {
            owner: Head { owner, target },
            params,
            headers,
        })
    }

    /// # Safety
    /// Both field sets must be produced by `R` from this exact head.
    pub const unsafe fn new(
        owner: Head<O, F>,
        params: R::RawParams,
        headers: R::RawHeaders,
    ) -> Self {
        Self {
            owner,
            params,
            headers,
        }
    }

    pub fn borrow(&self) -> Parsed<Head<&[u8], F>, R> {
        Parsed {
            owner: self.owner.borrow(),
            params: self.params,
            headers: self.headers,
        }
    }
}

impl<H, R: route::Schema> Parsed<H, R> {
    pub const fn owner(&self) -> &H {
        &self.owner
    }

    pub fn into_owner(self) -> H {
        self.owner
    }

    pub const fn params(&self) -> &R::RawParams {
        &self.params
    }

    pub const fn headers(&self) -> &R::RawHeaders {
        &self.headers
    }
}

impl<F: proof::Proof, R: route::Schema<Frame = F>> Parsed<Head<Bytes, F>, R> {
    pub fn tagged<const QUERY: bool>(
        headers: &mut R::RawHeaders,
        fields: Iter<'_>,
        form: Form,
        target: &Entries<'_, true>,
        path_end: usize,
    ) -> Result<(), FieldError<R::Error>> {
        for field in fields {
            let (tag, range, value) = field.map_err(FieldError::Storage)?;
            let slot = match tag {
                Tag::CONTENT_LENGTH => R::slice(Name::ContentLength.wire()),
                Tag::AUTHORITY | Tag::PROTOCOL => continue,
                Tag::HOST => R::slice(Name::Host.wire()),
                other => {
                    let slot = other.user_slot().ok_or(FieldError::BadRequest)?;
                    Some(R::Header::from_tag(slot).map_err(FieldError::Slot)?)
                }
            };
            if let Some(slot) = slot {
                assign::<R>(headers, slot, range.start, value)?;
            }
        }
        query::<R, QUERY>(headers, form, target, path_end).map_err(FieldError::Schema)
    }

    pub fn named<'a, const QUERY: bool>(
        headers: &mut R::RawHeaders,
        fields: impl Iterator<Item = (record::Entry<'a>, ops::Range<usize>)>,
        host: &mut Option<ops::Range<usize>>,
        form: Form,
        target: &Entries<'_, true>,
        path_end: usize,
    ) -> Result<(), FieldError<R::Error>> {
        for (field, range) in fields {
            if field.name == Name::Host.wire() {
                *host = Some(range.clone());
            }
            if let Some(slot) = R::slice(field.name) {
                assign::<R>(headers, slot, range.start, field.value)?;
            }
        }
        query::<R, QUERY>(headers, form, target, path_end).map_err(FieldError::Schema)
    }

    pub fn retain(self) -> Parsed<Head<storage::Shared, F>, R> {
        Parsed {
            owner: self.owner.retain(),
            params: self.params,
            headers: self.headers,
        }
    }
}

impl<F: proof::Proof, R: route::Schema<Frame = F>> Parsed<Head<storage::Shared, F>, R> {
    pub fn with_id<'d>(self, id: Id<'d>) -> Parsed<Parts<'d, F>, R> {
        Parsed {
            owner: Parts::from_head(id, self.owner),
            params: self.params,
            headers: self.headers,
        }
    }
}
