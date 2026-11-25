use std::ops::ControlFlow;

use o3::buffer::resident::bound;
use sark_http::{method::Method, payload::response::dispatch, request::Form};

/// A protocol-neutral view of a routed request head.
#[derive(Clone, Copy)]
pub struct Head<'req> {
    method: &'req Method,
    form: Form,
    path: Option<&'req [u8]>,
    authority: Option<&'req [u8]>,
}

impl<'req> Head<'req> {
    #[doc(hidden)]
    pub const fn from_parts(
        method: &'req Method,
        form: Form,
        path: Option<&'req [u8]>,
        host: Option<&'req [u8]>,
    ) -> Self {
        Self {
            method,
            form,
            path: match form {
                Form::Authority => None,
                Form::Path | Form::Root | Form::Asterisk | Form::Extended => path,
            },
            authority: host,
        }
    }

    pub const fn method(&self) -> &'req Method {
        self.method
    }

    pub const fn form(&self) -> Form {
        self.form
    }

    /// Authority-form requests have no path; asterisk-form requests retain `*`.
    pub const fn path(&self) -> Option<&'req [u8]> {
        self.path
    }

    pub const fn authority(&self) -> Option<&'req [u8]> {
        self.authority
    }
}

pub trait Guard<S> {
    type Egress<'d>: bound::Bound + 'd;

    fn check<'req, 'd, W>(
        head: Head<'req>,
        state: &'req S,
        writer: W,
    ) -> ControlFlow<W::Done, W>
    where
        'd: 'req,
        S: 'req,
        W: dispatch::Transaction<'req, 'd, Stream = dispatch::Never>;
}

impl<S, G: Guard<S>, H: Guard<S>> Guard<S> for (G, H) {
    type Egress<'d> = bound::Max<G::Egress<'d>, H::Egress<'d>>;

    fn check<'req, 'd, W>(
        head: Head<'req>,
        state: &'req S,
        writer: W,
    ) -> ControlFlow<W::Done, W>
    where
        'd: 'req,
        S: 'req,
        W: dispatch::Transaction<'req, 'd, Stream = dispatch::Never>,
    {
        let writer = match G::check(head, state, writer) {
            ControlFlow::Continue(writer) => writer,
            ControlFlow::Break(done) => return ControlFlow::Break(done),
        };
        H::check(head, state, writer)
    }
}
