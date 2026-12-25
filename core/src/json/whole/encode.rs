use crate::json::{self, derive, encode, least};
use o3::data::bytes::write;
use std::collections;

impl<'a, W, M, T: crate::Encode<M> + ?Sized> crate::Encode<W> for &'a T
where
    W: derive::Whole<Parts = (M, ())>,
    (M, ()): derive::Parts<Whole = W>,
{
    const OPEN: &'static str = T::OPEN;
    const CLOSE: &'static str = T::CLOSE;
    const LEAST: usize = T::LEAST;

    #[inline(always)]
    fn encode(&self, out: &mut json::Writer<'_>) {
        T::encode(self, out);
    }

    #[inline(always)]
    fn least(&self) -> usize {
        T::least(self)
    }

    #[inline(always)]
    fn guess(&self) -> usize {
        T::guess(self)
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        out: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, 'a, W, M, T, P> {
        T::field(self, out, head)
    }
}

impl<W, M, T: crate::Encode<M> + ?Sized> crate::Encode<W> for Box<T>
where
    W: derive::Whole<Parts = (M, ())>,
    (M, ()): derive::Parts<Whole = W>,
{
    const OPEN: &'static str = T::OPEN;
    const CLOSE: &'static str = T::CLOSE;
    const LEAST: usize = T::LEAST;

    #[inline(always)]
    fn encode(&self, out: &mut json::Writer<'_>) {
        T::encode(self, out);
    }

    #[inline(always)]
    fn least(&self) -> usize {
        T::least(self)
    }

    #[inline(always)]
    fn guess(&self) -> usize {
        T::guess(self)
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        out: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, W, M, T, P> {
        T::field(self, out, head)
    }
}

impl<W, M, T: crate::Encode<M>> crate::Encode<W> for Option<T>
where
    W: derive::Whole<Parts = (M, ())>,
    (M, ()): derive::Parts<Whole = W>,
{
    const LEAST: usize = if T::LEAST < encode::NULL.len() {
        T::LEAST
    } else {
        encode::NULL.len()
    };

    #[inline]
    fn encode(&self, out: &mut json::Writer<'_>) {
        let rest = self.field(out, "");
        out.run(rest);
    }

    #[inline(always)]
    fn least(&self) -> usize {
        self.as_ref().map_or(encode::NULL.len(), T::least)
    }

    #[inline(always)]
    fn guess(&self) -> usize {
        self.as_ref().map_or(encode::NULL.len(), T::guess)
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        out: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, W, M, T, P> {
        match self {
            Some(value) => {
                use crate::json::derive::{Close, Open};
                let head = (head, Open::of(value));
                (Some((value.field(out, head), Close::of(value))), None)
            }
            None => (None, Some((head, encode::NULL))),
        }
    }
}

impl<W, M, T: crate::Encode<M>> crate::Encode<W> for [T]
where
    W: derive::Whole<Parts = (M, ())>,
    (M, ()): derive::Parts<Whole = W>,
{
    const OPEN: &'static str = "[";
    const CLOSE: &'static str = "]";
    const LEAST: usize = 2;

    fn encode(&self, out: &mut json::Writer<'_>) {
        out.list(self);
    }

    fn least(&self) -> usize {
        least::items(self)
    }

    #[inline(always)]
    fn guess(&self) -> usize {
        least::alike(self)
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        out: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, W, M, T, P> {
        out.items(head, self)
    }
}

impl<W, M, T: crate::Encode<M>> crate::Encode<W> for Vec<T>
where
    W: derive::Whole<Parts = (M, ())>,
    (M, ()): derive::Parts<Whole = W>,
{
    const OPEN: &'static str = "[";
    const CLOSE: &'static str = "]";
    const LEAST: usize = 2;

    fn encode(&self, out: &mut json::Writer<'_>) {
        out.list(self);
    }

    fn least(&self) -> usize {
        least::items(self)
    }

    #[inline(always)]
    fn guess(&self) -> usize {
        least::alike(self)
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        out: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, W, M, T, P> {
        out.items(head, self)
    }
}

impl<W, M, T: crate::Encode<M>, const N: usize> crate::Encode<W> for [T; N]
where
    W: derive::Whole<Parts = (M, ())>,
    (M, ()): derive::Parts<Whole = W>,
{
    const OPEN: &'static str = "[";
    const CLOSE: &'static str = "]";
    const LEAST: usize = 2;

    fn encode(&self, out: &mut json::Writer<'_>) {
        out.list(self);
    }

    fn least(&self) -> usize {
        least::items(self)
    }

    #[inline(always)]
    fn guess(&self) -> usize {
        least::alike(self)
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        out: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, W, M, T, N, P> {
        out.items(head, self)
    }
}

impl<W, M, K: AsRef<str>, V: crate::Encode<M>> crate::Encode<W> for collections::BTreeMap<K, V>
where
    W: derive::Whole<Parts = (M, ())>,
    (M, ()): derive::Parts<Whole = W>,
{
    const LEAST: usize = 2;

    fn encode(&self, out: &mut json::Writer<'_>) {
        use crate::json::pairs::object;
        object(self.iter(), out);
    }

    fn least(&self) -> usize {
        use crate::json::{least::list, pairs::SIGNS};
        list(self.len(), SIGNS + V::LEAST)
    }
}
