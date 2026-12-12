use o3::buffer::segments;
use sark_core::manifold::{Invoke, Route};
use sark_core::route::Schema;
use sark_http::field;
use sark_http::field::date::Omit;
use sark_http::payload::response::Body as _;
use sark_http::payload::response::dispatch;
use sark_http::payload::response::dispatch::route::{Policy, PolicyOf};
use std::convert::Infallible;

use std::cell::Cell;

use sark_h2::server::service::Request;
use sark_http::{
    o3::buffer::resident::bound,
    payload::response::{Output, headers::Application, status::Code},
    request::Source,
};

use crate::common::headers::TEXT;

pub const BURST: usize = 256;

#[derive(Default)]
pub struct Trace {
    pub flood: Cell<usize>,
    pub seen: Cell<Option<usize>>,
    pub mismatch: Cell<Option<(Option<usize>, Option<usize>)>>,
}

pub struct Fairness<'a, F> {
    pub trace: &'a Trace,
    pub first: F,
}

impl<F: Fn()> PolicyOf for Fairness<'_, F> {
    type Stamp = Omit;
    const POLICY: Policy = Policy::PLAIN;
}

impl<F: Fn()> Route<Self> for Fairness<'_, F> {
    type Request = Request;
    type Kind = dispatch::Sync;
    type Stream<'d> = dispatch::Never;
    type Bound<'d> = bound::Unbounded;
}

impl<'d, 'value, F: Fn()>
    Invoke<
        'd,
        Self,
        &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>,
        Infallible,
    > for Fairness<'_, F>
{
    type Response<'req>
        = Output<
        [field::Entry<'req, Application>; 1],
        &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>,
    >
    where
        'd: 'req,
        Self: 'req;

    fn invoke<'req, 'state, O: Source + 'req>(
        request: <Request as Schema>::View<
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
        let pointer = request.body.as_slice().map(|bytes| bytes.as_ptr().addr());
        if request.path() == Some(&b"/ingress-probe"[..]) {
            state.trace.seen.set(Some(state.trace.flood.get()));
        } else {
            state.trace.flood.set(state.trace.flood.get() + 1);
            if state.trace.flood.get() == 1 {
                (state.first)();
            }
        }
        let response = Output::new(Code::OK, [TEXT], request.body);
        let returned = response
            .body()
            .as_slice()
            .map(|bytes| bytes.as_ptr().addr());
        if (pointer.is_none() || returned != pointer) && state.trace.mismatch.get().is_none() {
            state.trace.mismatch.set(Some((pointer, returned)));
        }
        response
    }
}
