use o3::buffer::segments;
use sark_core::manifold::{Invoke, Route};
use sark_core::route::Schema;
use sark_http::payload::response::dispatch;
use std::convert::Infallible;

use o3::{buffer::storage, mem::rc};
use sark_h2::server::service::Request;
use sark_http::{
    o3::buffer::resident::bound,
    payload::{
        fixed::Body,
        response::{Fixed, Static, headers::Entry, status::Code},
    },
};

use crate::common::headers::TEXT;

pub struct Repeater(pub storage::Shared);

impl Repeater {
    pub fn try_reply<'a>(&self) -> Result<Fixed<[Entry<'a>; 1], storage::Shared>, rc::Error> {
        Ok(Fixed::new(Code::OK, [TEXT], self.0.try_clone()?))
    }
}

impl Route<Self> for Repeater {
    type Request = Request;
    type Kind = dispatch::Sync;
    type Stream<'d> = dispatch::Never;
    type Bound<'d> = bound::Max<bound::Unbounded, bound::AtMost<0>>;
}

impl<'d, 'value>
    Invoke<
        'd,
        Self,
        &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>,
        Infallible,
    > for Repeater
{
    type Response<'req>
        = Result<Fixed<[Entry<'req>; 1], storage::Shared>, Static<'d, [Entry<'req>; 0]>>
    where
        'd: 'req,
        Self: 'req;

    fn invoke<'req, 'state, O: sark_http::request::Source + 'req>(
        _: <Request as Schema>::View<
            'req,
            'd,
            O,
            &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>,
        >,
        state: &'state Self,
    ) -> Self::Response<'req>
    where
        'state: 'req,
        'd: 'req,
    {
        match state.try_reply() {
            Ok(reply) => Ok(reply),
            Err(rc::Error::Exhausted) => {
                Err(Static::new(Code::SERVICE_UNAVAILABLE, [], Body::new(b"")))
            }
        }
    }
}
