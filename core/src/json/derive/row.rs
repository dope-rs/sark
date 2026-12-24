use crate::json::{self, derive};
use o3::data::bytes::write;
use std::marker;

/// marks a record of a database
pub struct Row<M>(marker::PhantomData<M>);

type Form<R> = <R as write::Record>::Shape;
type Fields<R> = <R as write::Record>::Fields;

impl<M, R> crate::Encode<Row<M>> for R
where
    for<'x> &'x R: write::Record<Shape: derive::Shape<Fields<&'x R>, M>>,
{
    const OPEN: &'static str = <Form<&R> as derive::Shape<Fields<&R>, M>>::OPEN;
    const CLOSE: &'static str = "}";
    const LEAST: usize = <Form<&R> as derive::Shape<Fields<&R>, M>>::LEAST;

    #[inline(always)]
    fn encode(&self, out: &mut json::Writer<'_>) {
        use crate::json::derive::{Close, Open};
        let run = self.field(out, Open::<R, Row<M>>::of(self));
        out.run((run, Close::<R, Row<M>>::of(self)));
    }

    #[inline(always)]
    fn field<'s, P: write::Phrase>(
        &'s self,
        out: &mut json::Writer<'_>,
        head: P,
    ) -> impl write::Phrase + use<'s, M, R, P> {
        <Form<&'s R> as derive::Shape<Fields<&'s R>, M>>::field(
            write::Record::fields(self),
            out,
            head,
        )
    }
}
