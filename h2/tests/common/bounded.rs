use o3::buffer::segments;
use sark_core::manifold::{Invoke, Route};
use sark_core::route::Schema;
use sark_http::payload::response::dispatch;
use std::convert::Infallible;

use std::cell::Cell;

use o3::buffer::resident::bound;
use sark_h2::server::service::Request;
use sark_http::payload::response::{Output, status::Code};
use sark_http::request::Source;

pub const BODY_LEN: usize = 64 << 10;

pub struct Oversized<'a, const LIMIT: usize>(pub &'a Cell<usize>);

impl<const LIMIT: usize> Route<Self> for Oversized<'_, LIMIT> {
    type Request = Request;
    type Kind = dispatch::Sync;
    type Stream<'d> = dispatch::Never;
    type Bound<'d> = bound::Unbounded;
}

impl<'d, 'value, const LIMIT: usize>
    Invoke<
        'd,
        Self,
        &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>,
        Infallible,
    > for Oversized<'_, LIMIT>
{
    type Response<'req>
        = Output<(), Vec<u8>>
    where
        'd: 'req,
        Self: 'req;

    fn invoke<'req, 'state, O: Source + 'req>(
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
        state.0.set(state.0.get() + 1);
        Output::new(Code::OK, (), vec![b'x'; BODY_LEN])
    }
}
