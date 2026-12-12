use crate::session;
use sark_core::{request, route};
use sark_http::{
    h1::head::line,
    method::Known,
    request::query::{Entries, Uri},
};

pub struct Eager<R: route::Schema, const QUERY: bool>(pub session::raw::Query<R::RawHeaders>);

impl<R, const QUERY: bool> line::Capture for Eager<R, QUERY>
where
    R: route::Schema,
    R::Head: request::raw::Compressed<R>,
{
    fn query<const LINE: bool>(
        &mut self,
        _: Known,
        _: &[u8],
        entries: &mut Entries<'_, false, Uri<LINE>>,
    ) {
        if R::SCALAR_QUERY
            && let Some(input) =
                <R::Head as request::raw::Compressed<R>>::query::<QUERY, false, _>(Some(entries))
        {
            self.0 = session::raw::Query::ready(
                <R::Head as request::raw::Compressed<R>>::query_fields(&input),
            );
        }
    }
}
