use crate::session::serve::Query;
use sark_core::{
    http::{h1::head::line, method::Known},
    request::query::{Entries, Uri},
};
use sark_core::{request::binding, route, route::field::query::Fields};

pub struct Eager<R: route::Schema>(pub Query<R::RawHeaders>);

impl<R: route::Schema> line::Capture for Eager<R>
where
    R::Head: binding::Compressed<R>,
{
    fn query<const LINE: bool>(
        &mut self,
        _: Known,
        _: &[u8],
        entries: &mut Entries<'_, false, Uri<LINE>>,
    ) {
        let () = <R::Head as binding::Compressed<R>>::VALID_QUERY;
        if R::SCALAR_QUERY && <R::Query as Fields<R>>::READ {
            let valid = <R::Query as Fields<R>>::parse(&mut self.0.raw, entries).is_ok();
            if !valid {
                self.0.raw = R::RawHeaders::default();
            }
            self.0.parsed = Some(valid);
        }
    }
}
