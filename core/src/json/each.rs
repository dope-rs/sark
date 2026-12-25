use crate::json::{self, derive};
use o3::data::bytes::write;

/// the items of an iterator, written as a list
#[derive(Clone)]
pub struct Each<I>(pub I);

impl<W, M, T, I> crate::Encode<W> for Each<I>
where
    W: derive::Whole<Parts = (M, ())>,
    (M, ()): derive::Parts<Whole = W>,
    T: crate::Encode<M>,
    I: Iterator<Item = T> + Clone,
{
    const OPEN: &'static str = "[";
    const CLOSE: &'static str = "]";
    const LEAST: usize = 2;

    fn encode(&self, out: &mut json::Writer<'_>) {
        out.list(self.0.clone());
    }

    #[inline(always)]
    fn least(&self) -> usize {
        use crate::json::least::list;
        list(self.0.size_hint().0, T::LEAST)
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        out: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, W, M, T, I, P> {
        out.items(head, self.0.clone())
    }
}
