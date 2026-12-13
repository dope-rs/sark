use std::{convert::Infallible, mem, ops};

use o3::{
    buffer::{pool, storage},
    mem::{Rejected, rc},
};
use sark_http::{
    field::{
        head::Name,
        metadata::{
            block::{self, Form},
            map::record,
            packed,
            section::{
                self,
                state::decode,
                storage::{Bytes, Iter, Tag},
            },
        },
    },
    request,
    request::{
        Bound, Error, Id, Layout, Slot, Source, Target,
        query::{Entries, Syntax},
        span::Span,
    },
};

use crate::{
    decode::FieldError,
    request::{
        BindError, Parts, Projection, Values, Wire,
        frame::proof::{self, Bind as _, Shape as _},
    },
    route::{self, Schema, field::query},
};

/// A validated head over immutable wire storage.
pub struct Head<O: Source, P: proof::Shape = proof::Plan> {
    pub(super) owner: P::Set<O::Storage>,
    pub(super) form: request::Form,
}

const _: () = {
    assert!(mem::size_of::<Head<&'static [u8]>>() == 5 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Head<&'static [u8]>>>() == mem::size_of::<Head<&[u8]>>());
    assert!(
        mem::size_of::<Head<&'static [u8], proof::Plan<1, 1, 0, (), proof::Peer>>>()
            <= mem::size_of::<Head<&'static [u8]>>()
    );
    assert!(!mem::needs_drop::<Head<&'static [u8]>>());
};

impl<O: Source + Into<<O as Source>::Storage>, P: proof::Bind<(), (), Values = ()>> Head<O, P> {
    pub fn bind(owner: O, layout: request::Layout) -> Result<Self, BindError> {
        Self::try_bound(Bound::try_bind(owner, layout).map_err(BindError::Layout)?)
    }

    pub fn try_bound(bound: Bound<O>) -> Result<Self, BindError> {
        let (owner, layout) = bound.into_parts();
        let (owner, ()) = P::bind(owner.into(), layout, (), ())
            .map_err(|rejected| BindError::Layout(rejected.discard()))?;
        Ok(Self {
            owner,
            form: layout.target().form(),
        })
    }
}

impl<O: Source, P: proof::Shape> AsRef<[u8]> for Head<O, P> {
    fn as_ref(&self) -> &[u8] {
        P::bytes::<O::Storage>(&self.owner)
    }
}

impl<O: Source, P: proof::Shape> Head<O, P> {
    pub const fn form(&self) -> request::Form {
        self.form
    }

    pub fn path(&self) -> &[u8] {
        match P::route::<O::Storage>(&self.owner) {
            Some(path) => path,
            None if self.form == request::Form::Root => b"/",
            None => b"*",
        }
    }

    pub fn authority(&self) -> Option<&[u8]> {
        P::peer::<O::Storage>(&self.owner)
    }
}

impl<O: Source> Head<O> {
    pub const fn owner(&self) -> &O::Storage {
        self.owner.source()
    }
}

impl<'a, P: proof::Shape> Head<&'a [u8], P> {
    pub fn wire(&self) -> (&'a [u8], Option<&'a [u8]>) {
        P::wire(&self.owner)
    }
}

impl<const PREFIX: usize> From<Head<packed::Decoded<pool::Span, PREFIX>>>
    for Head<packed::Decoded<Bytes, PREFIX>>
{
    fn from(head: Head<packed::Decoded<pool::Span, PREFIX>>) -> Self {
        Self {
            owner: head.owner.freeze(),
            form: head.form,
        }
    }
}

type Selected<'a, H, E> = Result<(Option<H>, usize, &'a [u8]), FieldError<E>>;

fn read<'a, R: Schema, const QUERY: bool>(
    headers: &mut R::RawHeaders,
    fields: impl Iterator<Item = Selected<'a, R::Header, R::Error>>,
    form: Form,
    target: &Entries<'_, true>,
    path_end: usize,
) -> Result<(), FieldError<R::Error>> {
    for field in fields {
        let (Some(slot), start, value) = field? else {
            continue;
        };
        let span = Span::checked(start, value.len()).map_err(FieldError::Span)?;
        R::assign(headers, Some(slot), value, span, None).map_err(FieldError::Schema)?;
    }
    if QUERY
        && matches!(form, Form::Path | Form::ExtendedConnect)
        && let Some(mut entries) = target.after(path_end)
    {
        <R::Query as query::Fields<R>>::parse(headers, &mut entries).map_err(FieldError::Schema)?;
    }
    Ok(())
}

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

    fn compressed<P: section::Policy, S>(
        head: decode::Head<P, block::Plan, S>,
        path: Option<ops::Range<usize>>,
        path_len: usize,
        pseudo: Option<ops::Range<usize>>,
        host: Option<ops::Range<usize>>,
        params: R::RawParams,
        headers: R::RawHeaders,
    ) -> Result<Self::Data<Bytes>, BindError>;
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

    fn compressed<P: section::Policy, S>(
        head: decode::Head<P, block::Plan, S>,
        path: Option<ops::Range<usize>>,
        path_len: usize,
        pseudo: Option<ops::Range<usize>>,
        host: Option<ops::Range<usize>>,
        params: R::RawParams,
        headers: R::RawHeaders,
    ) -> Result<Self::Data<Bytes>, BindError> {
        let bound =
            Bound::try_kept(head, path, path_len, pseudo, host).map_err(BindError::Layout)?;
        let (owner, layout) = bound.into_parts();
        Parsed::<Head<Bytes, R::Frame>, R>::select(owner, layout, params, headers)
            .map_err(Rejected::discard)
    }
}

impl<R: route::Schema<Frame = proof::Plan, RawParams = ()>, T: From<R::RawHeaders> + Copy>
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

    fn compressed<P: section::Policy, S>(
        head: decode::Head<P, block::Plan, S>,
        path: Option<ops::Range<usize>>,
        _: usize,
        pseudo: Option<ops::Range<usize>>,
        _: Option<ops::Range<usize>>,
        (): (),
        headers: R::RawHeaders,
    ) -> Result<T, BindError> {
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
    pub(super) owner: H,
    pub(super) headers: <R::Frame as proof::Bind<R::RawParams, R::RawHeaders>>::Values,
}

impl<O, R: route::Schema> Parsed<Head<O, R::Frame>, R>
where
    O: Source + Into<<O as Source>::Storage> + From<<O as Source>::Storage>,
{
    pub fn try_bind(
        owner: O,
        layout: Layout,
        params: R::RawParams,
        headers: R::RawHeaders,
    ) -> Result<Self, Rejected<O, BindError>> {
        if layout.target_in(owner.as_ref()).is_none() {
            return Err(Rejected::new(owner, BindError::Layout(Error::InvalidRange)));
        }
        Self::select(owner, layout, params, headers)
    }

    fn select(
        owner: O,
        layout: Layout,
        params: R::RawParams,
        headers: R::RawHeaders,
    ) -> Result<Self, Rejected<O, BindError>> {
        let (owner, headers) = match R::Frame::bind(owner.into(), layout, params, headers) {
            Ok(bound) => bound,
            Err(rejected) => {
                let (owner, error) = rejected.into_parts();
                return Err(Rejected::new(O::from(owner), BindError::Layout(error)));
            }
        };
        Ok(Self {
            owner: Head {
                owner,
                form: layout.target().form(),
            },
            headers,
        })
    }
}

impl<H, R: route::Schema> Parsed<H, R> {
    pub const fn owner(&self) -> &H {
        &self.owner
    }

    pub const fn headers(&self) -> &<R::Frame as proof::Bind<R::RawParams, R::RawHeaders>>::Values {
        &self.headers
    }
}

impl<R: route::Schema> Parsed<Head<Bytes, R::Frame>, R> {
    pub fn tagged<const QUERY: bool>(
        headers: &mut R::RawHeaders,
        fields: Iter<'_>,
        form: Form,
        target: &Entries<'_, true>,
        path_end: usize,
    ) -> Result<(), FieldError<R::Error>> {
        let fields = fields.map(|field| {
            let (tag, range, value) = field.map_err(FieldError::Storage)?;
            let slot = match tag {
                Tag::CONTENT_LENGTH => R::slice(Name::ContentLength.wire()),
                Tag::AUTHORITY | Tag::PROTOCOL => None,
                Tag::HOST => R::slice(Name::Host.wire()),
                other => {
                    let slot = other.user_slot().ok_or(FieldError::BadRequest)?;
                    Some(R::Header::from_tag(slot).map_err(FieldError::Slot)?)
                }
            };
            Ok((slot, range.start, value))
        });
        read::<R, QUERY>(headers, fields, form, target, path_end)
    }

    pub fn named<'a, const QUERY: bool>(
        headers: &mut R::RawHeaders,
        fields: impl Iterator<Item = (record::Entry<'a>, ops::Range<usize>)>,
        host: &mut Option<ops::Range<usize>>,
        form: Form,
        target: &Entries<'_, true>,
        path_end: usize,
    ) -> Result<(), FieldError<R::Error>> {
        let fields = fields.map(|(field, range)| {
            if field.name == Name::Host.wire() {
                *host = Some(range.clone());
            }
            Ok((R::slice(field.name), range.start, field.value))
        });
        read::<R, QUERY>(headers, fields, form, target, path_end)
    }
}

impl<R: route::Schema> Parsed<Head<storage::Shared, R::Frame>, R> {
    pub fn release(self) -> storage::Shared {
        R::Frame::take(self.owner)
    }

    pub fn with_id<'d>(self, id: Id<'d>) -> Parsed<Parts<'d, R::Frame>, R> {
        Parsed {
            owner: Parts::from_head(id, self.owner),
            headers: self.headers,
        }
    }
}

impl<O: Source, R, const N: usize, const M: usize, const C: usize, H, A: proof::Authority>
    Parsed<Head<O, proof::Plan<N, M, C, H, A>>, R>
where
    R: Schema<Frame = proof::Plan<N, M, C, H, A>>,
{
    pub fn field<const I: usize>(&self) -> Option<&[u8]> {
        const { assert!(I >= 2 - A::REQUIRED as usize) };
        Some(self.owner.owner.view::<I>()?.as_slice())
    }
}

impl<'d, R, const N: usize, const M: usize, const C: usize, H, A: proof::Authority>
    Parsed<Parts<'d, proof::Plan<N, M, C, H, A>>, R>
where
    R: Schema<Frame = proof::Plan<N, M, C, H, A>>,
{
    pub fn field<const I: usize>(&self) -> Result<Option<request::Bytes<'d>>, rc::Error> {
        const { assert!(I >= 2 - A::REQUIRED as usize) };
        let Some(view) = self.owner.head.owner.view::<I>() else {
            return Ok(None);
        };
        Ok(Some(request::Bytes::from_shared(
            self.owner.id,
            view.try_retain()?,
        )))
    }
}

impl<O: Source, R, const N: usize, const M: usize, const C: usize, H>
    Parsed<Head<O, proof::Plan<N, M, C, H, proof::Peer>>, R>
where
    R: Schema<Frame = proof::Plan<N, M, C, H, proof::Peer>>,
{
    pub fn peer(&self) -> &[u8] {
        self.owner.owner.fixed::<C>().as_slice()
    }
}

impl<'d, R, const N: usize, const M: usize, const C: usize, H>
    Parsed<Parts<'d, proof::Plan<N, M, C, H, proof::Peer>>, R>
where
    R: Schema<Frame = proof::Plan<N, M, C, H, proof::Peer>>,
{
    pub fn peer(&self) -> Result<request::Bytes<'d>, rc::Error> {
        let frame = self.owner.head.owner.fixed::<C>().try_retain()?;
        Ok(request::Bytes::from_shared(self.owner.id, frame))
    }
}
