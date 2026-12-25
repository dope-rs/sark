use crate::{
    json::{self, derive},
    reply,
};
use o3::data::bytes::write;
use std::marker;

/// marks a record of a database, and as `Row<[M]>` all those that it answers with
pub struct Row<M: ?Sized>(marker::PhantomData<M>);

type Form<R> = <R as write::Record>::Shape;
type Fields<R> = <R as write::Record>::Fields;

#[diagnostic::do_not_recommend]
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

#[diagnostic::do_not_recommend]
impl<M, R> crate::Encode<Row<[M]>> for R
where
    R: write::Records<Error: Into<crate::Error>>,
    for<'r> R::Row<'r>: crate::Encode<Row<M>>,
{
    const LEAST: usize = 2;

    fn encode(&self, out: &mut json::Writer<'_>) {
        let rest = self.field(out, "");
        out.run(rest);
    }

    fn least(&self) -> usize {
        use crate::json::least::list;
        let row = <R::Row<'_> as crate::Encode<Row<M>>>::LEAST;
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
        (out.walk::<Row<M>, Lent<'s, R>>(self.walk()), "]")
    }
}

#[diagnostic::do_not_recommend]
impl<M: ?Sized, R: crate::Encode<Row<M>>> reply::Body<Row<M>> for R {
    const MEDIA: &'static reply::Media = &reply::JSON;

    #[inline(always)]
    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()> {
        out.json(&self, head)
    }

    #[inline(always)]
    fn least(&self) -> usize {
        crate::Encode::least(self)
    }

    #[inline(always)]
    fn guess(&self) -> usize {
        crate::Encode::guess(self)
    }
}

#[diagnostic::do_not_recommend]
impl<M: ?Sized, R: crate::Encode<Row<M>>> crate::Response<Row<M>> for R {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        out.json(&self)
    }
}
