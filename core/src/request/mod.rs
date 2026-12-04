//! Validated request ownership and projection.

use std::{borrow::Borrow, mem, ops};

use o3::{
    buffer::{pool, storage},
    mem::{Rejected, rc},
};
use sark_http::{
    field::metadata::{
        packed,
        section::storage::{Block, Bytes},
    },
    request,
    request::{Bound, Error, Form, Id, Layout, span},
};

use crate::{body, request::frame::proof, route};

pub mod field;
pub mod frame;
pub mod path;
pub mod raw;

mod seal;
pub(in crate::request) use seal::Seal;

use request::Source;

pub trait Projection<R: route::Schema>: Seal {
    type Data<O: Source>;

    fn borrow<O: Source>(head: &Self::Data<O>) -> Self::Data<&[u8]>;
    fn retained(head: &Self::Data<storage::Shared>) -> usize;
    fn retain(head: Self::Data<Bytes>) -> Self::Data<storage::Shared>;
}

pub trait Read<R: route::Schema>: raw::Compressed<R> {
    fn project<O: Source>(head: raw::Parsed<Head<O, R::Frame>, R>) -> Self::Data<O>;
}

pub enum Wire {}
pub struct Values<T, O = ()> {
    pub value: T,
    pub owner: O,
}

impl<T, O> Borrow<T> for Values<T, O> {
    fn borrow(&self) -> &T {
        &self.value
    }
}

impl<R: route::Schema> Read<R> for Wire {
    fn project<O: Source>(head: raw::Parsed<Head<O, R::Frame>, R>) -> Self::Data<O> {
        head
    }
}

impl<R: route::Schema> Projection<R> for Wire {
    type Data<O: Source> = raw::Parsed<Head<O, R::Frame>, R>;

    fn borrow<O: Source>(head: &Self::Data<O>) -> Self::Data<&[u8]> {
        raw::Parsed::borrow(head)
    }

    fn retained(head: &Self::Data<storage::Shared>) -> usize {
        head.owner().as_ref().len()
    }

    fn retain(head: Self::Data<Bytes>) -> Self::Data<storage::Shared> {
        raw::Parsed::retain(head)
    }
}

impl<R: route::Schema<Frame = proof::Maybe, RawParams = ()>, T: From<R::RawHeaders> + Copy> Read<R>
    for Values<T>
{
    fn project<O: Source>(head: raw::Parsed<Head<O, R::Frame>, R>) -> T {
        let value = T::from(*head.headers());
        drop(head);
        value
    }
}

impl<R: route::Schema<Frame = proof::Maybe, RawParams = ()>, T: From<R::RawHeaders> + Copy>
    Projection<R> for Values<T>
{
    type Data<O: Source> = T;

    fn borrow<O: Source>(head: &T) -> T {
        *head
    }

    fn retained(_: &T) -> usize {
        0
    }

    fn retain(head: T) -> T {
        head
    }
}

impl<R: route::Schema> Projection<R> for packed::Decoded {
    type Data<O: Source> = Head<packed::Decoded<O>, R::Frame>;

    fn borrow<O: Source>(head: &Self::Data<O>) -> Self::Data<&[u8]> {
        Head {
            owner: head.owner.borrow(),
            target: head.target,
            authority: head.authority,
            route: head.route,
        }
    }

    fn retained(head: &Self::Data<storage::Shared>) -> usize {
        head.owner.as_bytes().len()
    }

    fn retain(head: Self::Data<Bytes>) -> Self::Data<storage::Shared> {
        Head {
            owner: head.owner.retain(),
            target: head.target,
            authority: head.authority,
            route: head.route,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum BindError {
    Layout(request::Error),
    Body(body::Error),
    Retain(rc::Error),
}

#[repr(transparent)]
#[derive(Clone, Copy)]
pub struct BodyLen {
    len: usize,
}

impl BodyLen {
    pub const fn new(len: usize) -> Self {
        Self { len }
    }

    pub const fn len(&self) -> usize {
        self.len
    }

    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }
}

#[doc(hidden)]
pub struct Parts<'d, P = proof::Maybe> {
    head: Head<storage::Shared, P>,
    id: Id<'d>,
}

impl<'d, P: proof::Proof> Parts<'d, P> {
    pub fn from_head(id: Id<'d>, head: Head<storage::Shared, P>) -> Self {
        Self { head, id }
    }

    pub fn try_frame_at(
        &self,
        range: ops::Range<usize>,
    ) -> Result<request::Bytes<'d>, frame::Error<rc::Error>> {
        let start = range.start;
        let end = range.end;
        let capacity = self.head.as_ref().len();
        if start > end {
            return Err(frame::Error::Order {
                start,
                end,
                capacity,
            });
        }
        let frame = self
            .head
            .owner()
            .try_get(start..end)
            .map_err(frame::Error::Retain)?
            .ok_or(frame::Error::Bounds {
                start,
                end,
                capacity,
            })?;
        Ok(request::Bytes::from_shared(self.id, frame))
    }

    #[doc(hidden)]
    pub const fn id(&self) -> Id<'d> {
        self.id
    }
}

const _: () = assert!(mem::size_of::<Parts<'static>>() <= 10 * mem::size_of::<usize>());
const _: () =
    assert!(mem::size_of::<Parts<'static, proof::Peer>>() <= mem::size_of::<Parts<'static>>());

/// A validated head over immutable wire storage.
///
pub struct Head<O, P = proof::Maybe> {
    owner: O,
    target: request::Target,
    authority: P,
    route: Route,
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
        Self::try_bound(request::Bound::try_bind(owner, layout).map_err(BindError::Layout)?)
    }

    pub fn borrow(&self) -> Head<&[u8], P> {
        Head {
            owner: self.owner.as_ref(),
            target: self.target,
            authority: self.authority,
            route: self.route,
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
        self.target.form()
    }

    pub fn into_owner(self) -> O {
        self.owner
    }

    pub const fn owner(&self) -> &O {
        &self.owner
    }
}

impl<O> Head<O, proof::Peer> {
    pub(in crate::request) const fn peer(&self) -> span::Span {
        self.authority.get()
    }
}

impl<P, const PREFIX: usize> From<Head<packed::Decoded<pool::Span, PREFIX>, P>> for Head<Bytes, P> {
    fn from(head: Head<packed::Decoded<pool::Span, PREFIX>, P>) -> Self {
        Self {
            owner: head.owner.into_bytes(),
            target: head.target,
            authority: head.authority,
            route: head.route,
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
            authority: head.authority,
            route: head.route,
        }
    }
}

impl<P: proof::Proof> Head<Bytes, P> {
    pub fn from_path(
        owner: Bytes,
        target: ops::Range<usize>,
        path_len: usize,
        peer: Option<ops::Range<usize>>,
    ) -> Result<Self, BindError> {
        let error = |cause| BindError::Layout(request::Error::Span(cause));
        let target = span::Span::from_range(target).map_err(error)?;
        let route = span::Span::checked(target.start(), path_len).map_err(error)?;
        let target =
            request::Target::from_span(request::Form::Path, target).map_err(BindError::Layout)?;
        let peer = peer
            .map(span::Span::from_range)
            .transpose()
            .map_err(error)?;
        let layout = request::Layout::new(target, peer, Some(route));
        Self::bind(owner, layout)
    }

    pub fn retain(self) -> Head<storage::Shared, P> {
        Head {
            owner: self.owner.into(),
            target: self.target,
            authority: self.authority,
            route: self.route,
        }
    }
}

#[derive(Clone, Copy)]
enum Route {
    Frame(span::Span),
    Literal(Literal),
}

#[derive(Clone, Copy)]
enum Literal {
    Root,
    Star,
}

const _: () = assert!(mem::size_of::<Route>() == mem::size_of::<span::Span>());

impl<O: Source, P: proof::Proof> Head<O, P> {
    pub fn try_bound(bound: Bound<O>) -> Result<Self, BindError> {
        let (owner, layout) = bound.into_parts();
        // SAFETY: Bound retains the immutable owner validated with this layout.
        unsafe { Self::try_parts(owner, layout) }.map_err(Rejected::discard)
    }

    /// # Safety
    /// `layout` must be valid for the exact immutable bytes retained by `owner`.
    unsafe fn try_parts(owner: O, layout: Layout) -> Result<Self, Rejected<O, BindError>> {
        let target = layout.target();
        let proof = match P::try_from(layout) {
            Ok(proof) => proof,
            Err(error) => return Err(Rejected::new(owner, BindError::Layout(error))),
        };
        let route = match target.form() {
            Form::Path | Form::Extended => {
                let Some(route) = layout.route() else {
                    return Err(Rejected::new(owner, BindError::Layout(Error::InvalidRange)));
                };
                Route::Frame(route)
            }
            Form::Root => Route::Literal(Literal::Root),
            Form::Asterisk | Form::Authority => Route::Literal(Literal::Star),
        };
        Ok(Self {
            owner,
            target,
            authority: proof,
            route,
        })
    }
}

impl<'a, P> Head<&'a [u8], P> {
    pub fn path(&self) -> &'a [u8] {
        match self.route {
            Route::Frame(span) => {
                // SAFETY: bind validates this route against the retained owner.
                unsafe { self.owner.get_unchecked(span.start()..span.end()) }
            }
            Route::Literal(Literal::Root) => b"/",
            Route::Literal(Literal::Star) => b"*",
        }
    }
}

impl<'a, P: proof::Proof> Head<&'a [u8], P> {
    pub fn authority(&self) -> Option<&'a [u8]> {
        self.authority.span().map(|span| {
            // SAFETY: bind validates this authority against the retained owner.
            unsafe { self.owner.get_unchecked(span.start()..span.end()) }
        })
    }
}
