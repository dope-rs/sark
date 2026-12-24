use crate::json::{self, derive};
use o3::data::bytes::write;
use std::marker;

/// marks the records that a database answers with
pub struct Rows<M>(marker::PhantomData<M>);

impl<M, R> crate::Encode<Rows<M>> for R
where
    R: write::Records<Error: Into<crate::Error>>,
    for<'r> R::Row<'r>: crate::Encode<derive::Row<M>>,
{
    const LEAST: usize = 2;

    fn encode(&self, out: &mut json::Writer<'_>) {
        let rest = self.field(out, "");
        out.run(rest);
    }

    fn least(&self) -> usize {
        use crate::json::least::list;
        let row = <R::Row<'_> as crate::Encode<derive::Row<M>>>::LEAST;
        list(write::Records::least(self), row)
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        out: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, M, R, P> {
        use crate::json::source::Lent;
        out.run((head, "["));
        (out.walk::<derive::Row<M>, Lent<'s, R>>(self.walk()), "]")
    }
}
