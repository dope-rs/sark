//! Validated request ownership and projection.

use std::{borrow::Borrow, mem};

use o3::{buffer::storage, mem::rc};
use sark_http::{
    field::metadata::{packed, section::storage::Bytes},
    h1::head::request,
    request::{Error, Id, Layout, Source},
};

use crate::{body, request::frame::proof, route};

pub mod binding;
pub mod field;
pub mod frame;

mod seal;
pub(in crate::request) use seal::Seal;

pub trait Projection<R: route::Schema>: Seal {
    type Data<O: Source>;

    fn retained(head: &Self::Data<storage::Shared>) -> usize;
    fn retain(head: Self::Data<Bytes>) -> Self::Data<storage::Shared>;
}

pub trait Read<R: route::Schema>: binding::Compressed<R> {
    type Layout: request::Projection;

    fn project<O: Source>(head: binding::Parsed<binding::Head<O, R::Frame>, R>) -> Self::Data<O>;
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
    type Layout = Layout;

    fn project<O: Source>(head: binding::Parsed<binding::Head<O, R::Frame>, R>) -> Self::Data<O> {
        head
    }
}

impl<R: route::Schema> Projection<R> for Wire {
    type Data<O: Source> = binding::Parsed<binding::Head<O, R::Frame>, R>;

    fn retained(head: &Self::Data<storage::Shared>) -> usize {
        head.owner().as_ref().len()
    }

    fn retain(head: Self::Data<Bytes>) -> Self::Data<storage::Shared> {
        use proof::Shape as _;
        binding::Parsed {
            owner: R::Frame::retain(head.owner),
            headers: head.headers,
        }
    }
}

impl<R: route::Schema<Frame = proof::Plan, RawParams = ()>, T: From<R::RawHeaders> + Copy> Read<R>
    for Values<T>
{
    type Layout = ();

    fn project<O: Source>(head: binding::Parsed<binding::Head<O, R::Frame>, R>) -> T {
        let value = T::from(*head.headers());
        drop(head);
        value
    }
}

impl<R: route::Schema<Frame = proof::Plan, RawParams = ()>, T: From<R::RawHeaders> + Copy>
    Projection<R> for Values<T>
{
    type Data<O: Source> = T;

    fn retained(_: &T) -> usize {
        0
    }

    fn retain(head: T) -> T {
        head
    }
}

impl<R: route::Schema<Frame = proof::Plan>> Projection<R> for packed::Decoded {
    type Data<O: Source> = binding::Head<packed::Decoded<O>, R::Frame>;

    fn retained(head: &Self::Data<storage::Shared>) -> usize {
        head.as_ref().len()
    }

    fn retain(head: Self::Data<Bytes>) -> Self::Data<storage::Shared> {
        binding::Head {
            owner: head.owner.retain(),
            form: head.form,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum BindError {
    Layout(Error),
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
pub struct Parts<'d, P: proof::Shape = proof::Plan> {
    head: binding::Head<storage::Shared, P>,
    id: Id<'d>,
}

impl<'d, P: proof::Shape> Parts<'d, P> {
    pub fn from_head(id: Id<'d>, head: binding::Head<storage::Shared, P>) -> Self {
        Self { head, id }
    }

    #[doc(hidden)]
    pub const fn id(&self) -> Id<'d> {
        self.id
    }
}

const _: () = assert!(mem::size_of::<Parts<'static>>() <= 10 * mem::size_of::<usize>());
const _: () = assert!(
    mem::size_of::<Parts<'static, proof::Plan<1, 1, 0, (), proof::Peer>>>()
        <= mem::size_of::<Parts<'static>>()
);
