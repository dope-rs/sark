//! what a derive writes and nobody types, and the marks that tell the ways of writing a value apart

mod group;
mod is;
mod key;
mod row;
mod shape;
mod steps;
mod text;

pub use group::Group;
pub use is::Is;
pub use key::{names::Names, table::Table};
pub use o3::data::bytes::write::Phrase;
pub use row::Row;
pub use shape::Shape;
pub use steps::Steps;
pub use text::Text;

use crate::json;
use o3::data::bytes::write;
use std::{borrow, marker};

pub(super) const LEAD: usize = 128;
pub(super) const END: usize = 16;

/// how far the straight way through a group of members went
#[derive(Clone, Copy, Debug)]
pub struct Asked {
    pub last: Option<&'static str>,
    pub is_whole: bool,
}

/// the member whose word says which arm an object is
#[derive(Clone, Copy, Debug)]
pub struct Tag {
    pub name: &'static str,
    pub is_seen: bool,
    pub is_strict: bool,
}

/// one of several groups, the arm whose word has been read
pub enum Arms<A, B> {
    Here(A),
    Next(B),
}

/// a word that no arm is known for
pub struct Word<'a>(pub borrow::Cow<'a, str>);

/// members that are written into an object that somebody else has opened
pub trait Members: crate::Encode {
    fn members<'s, P: Phrase>(
        &'s self,
        out: &mut json::Writer<'_>,
        head: P,
        comma: bool,
    ) -> (impl Phrase + use<'s, Self, P>, bool);
}

/// marks a value that holds one with a way of its own: `Vec<Price>`, `(Price, u8)`
pub struct Mark<M>(marker::PhantomData<M>);

/// what the parts of a value are marked with, told by its own mark: the first of them, and the rest
pub trait Whole {
    type Parts;
}

/// what a value is marked with, told by the marks of its parts: nothing, if none of them is
pub trait Parts {
    type Whole;
}

impl Whole for () {
    type Parts = ((), ());
}

impl<M, N> Whole for Mark<(M, N)> {
    type Parts = (M, N);
}

impl Parts for ((), ()) {
    type Whole = ();
}

impl<M, N> Parts for (Mark<M>, N) {
    type Whole = Mark<Self>;
}

impl<N> Parts for ((), Mark<N>) {
    type Whole = Mark<Self>;
}

/// a piece of JSON that is known when it is compiled: `,"id":` between two members, or a whole word
pub trait Piece {
    const TEXT: &'static str;
}

type Both<A, B> = marker::PhantomData<(*const A, *const B)>;

/// the end of one value, a piece, and the beginning of the next value
pub struct Join<K, A: ?Sized, M, B: ?Sized, N>(marker::PhantomData<(K, M, N)>, Both<A, B>);
/// how a value of this kind begins, and below how it ends
pub struct Open<T: ?Sized, M>(marker::PhantomData<M>, marker::PhantomData<T>);
pub struct Close<T: ?Sized, M>(marker::PhantomData<M>, marker::PhantomData<T>);

impl<const SIZE: usize, K, A, M, B, N> write::Tells<SIZE> for Join<K, A, M, B, N>
where
    K: Piece,
    A: crate::Encode<M> + ?Sized,
    B: crate::Encode<N> + ?Sized,
{
    const TEXT: write::Fixed<SIZE> = write::Fixed::BLANK
        .and(A::CLOSE.as_bytes())
        .and(K::TEXT.as_bytes())
        .and(B::OPEN.as_bytes());
}

impl<const SIZE: usize, T: crate::Encode<M> + ?Sized, M> write::Tells<SIZE> for Open<T, M> {
    const TEXT: write::Fixed<SIZE> = write::Fixed::BLANK.and(T::OPEN.as_bytes());
}

impl<const SIZE: usize, T: crate::Encode<M> + ?Sized, M> write::Tells<SIZE> for Close<T, M> {
    const TEXT: write::Fixed<SIZE> = write::Fixed::BLANK.and(T::CLOSE.as_bytes());
}

impl<K, A, M, B, N> Join<K, A, M, B, N>
where
    K: Piece,
    A: crate::Encode<M> + ?Sized,
    B: crate::Encode<N> + ?Sized,
{
    #[inline(always)]
    pub const fn text<const SIZE: usize>() -> write::Told<Self, SIZE> {
        write::Told::NEW
    }
}

impl<M, T: crate::Encode<M> + ?Sized> Open<T, M> {
    #[inline(always)]
    pub const fn of(_: &T) -> write::Told<Self, LEAD> {
        write::Told::NEW
    }
}

impl<M, T: crate::Encode<M> + ?Sized> Close<T, M> {
    #[inline(always)]
    pub const fn of(_: &T) -> write::Told<Self, END> {
        write::Told::NEW
    }
}

/// what stands in front of an item of a list
pub(super) struct Ends<T, M>(marker::PhantomData<(M, T)>);

impl<M, T: crate::Encode<M>> Ends<T, M> {
    pub(super) const SIZE: usize = T::CLOSE.len() + T::OPEN.len();

    pub(super) const fn first<const N: usize>(is_apart: bool) -> write::Lead<N> {
        write::Lead {
            text: write::Fixed::BLANK.and(T::OPEN.as_bytes()),
            own: if is_apart { Some(0) } else { None },
        }
    }

    pub(super) const fn next<const N: usize>(is_apart: bool) -> write::Lead<N> {
        let end = write::Fixed::BLANK.and(T::CLOSE.as_bytes()).and(b",");
        write::Lead {
            own: if is_apart { Some(end.len()) } else { None },
            text: end.and(T::OPEN.as_bytes()),
        }
    }
}
