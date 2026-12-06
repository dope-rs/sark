//! Validated request ownership and projection.

use std::{borrow::Borrow, mem, ops};

use o3::{buffer::storage, mem::rc};
use sark_http::{
    field::metadata::{packed, section::storage::Bytes},
    request,
    request::{Error, Form, Id, Layout, span},
};

use crate::{body, request::frame::proof, route};

pub mod field;
pub mod frame;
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
    fn project<O: Source>(head: raw::Parsed<raw::Head<O, R::Frame>, R>) -> Self::Data<O>;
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
    fn project<O: Source>(head: raw::Parsed<raw::Head<O, R::Frame>, R>) -> Self::Data<O> {
        head
    }
}

impl<R: route::Schema> Projection<R> for Wire {
    type Data<O: Source> = raw::Parsed<raw::Head<O, R::Frame>, R>;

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
    fn project<O: Source>(head: raw::Parsed<raw::Head<O, R::Frame>, R>) -> T {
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
    type Data<O: Source> = raw::Head<packed::Decoded<O>, R::Frame>;

    fn borrow<O: Source>(head: &Self::Data<O>) -> Self::Data<&[u8]> {
        raw::Head {
            owner: head.owner.borrow(),
            target: head.target,
        }
    }

    fn retained(head: &Self::Data<storage::Shared>) -> usize {
        head.owner.as_bytes().len()
    }

    fn retain(head: Self::Data<Bytes>) -> Self::Data<storage::Shared> {
        raw::Head {
            owner: head.owner.retain(),
            target: head.target,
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
    head: raw::Head<storage::Shared, P>,
    id: Id<'d>,
}

impl<'d, P: proof::Proof> Parts<'d, P> {
    pub fn from_head(id: Id<'d>, head: raw::Head<storage::Shared, P>) -> Self {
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

#[derive(Clone, Copy)]
struct Location<P> {
    form: Form,
    peer: P,
    route: Route,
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

impl<P: proof::Proof> TryFrom<Layout> for Location<P> {
    type Error = Error;

    fn try_from(layout: Layout) -> Result<Self, Error> {
        let form = layout.target().form();
        let peer = P::try_from(layout)?;
        let route = match form {
            Form::Path | Form::Extended => Route::Frame(layout.route().ok_or(Error::InvalidRange)?),
            Form::Root => Route::Literal(Literal::Root),
            Form::Asterisk | Form::Authority => Route::Literal(Literal::Star),
        };
        Ok(Self { form, peer, route })
    }
}
