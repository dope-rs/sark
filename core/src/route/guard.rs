use std::ops::ControlFlow;

use o3::{base::Either, buffer::resident::bound};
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
    type Reply<'req, 'd, Ranges: Copy + 'd>: dispatch::Response<
            'req,
            'd,
            (),
            Ranges,
            Kind = dispatch::Sync,
            Stream = dispatch::Never,
            Bound = Self::Egress<'d>,
        >
    where
        'd: 'req,
        S: 'req;

    fn check<'req, 'd, Ranges: Copy + 'd>(
        head: Head<'req>,
        state: &'req S,
    ) -> ControlFlow<Self::Reply<'req, 'd, Ranges>, ()>
    where
        'd: 'req,
        S: 'req;
}

impl<S, G: Guard<S>, H: Guard<S>> Guard<S> for (G, H) {
    type Egress<'d> = bound::Max<G::Egress<'d>, H::Egress<'d>>;
    type Reply<'req, 'd, Ranges: Copy + 'd>
        = Either<G::Reply<'req, 'd, Ranges>, H::Reply<'req, 'd, Ranges>>
    where
        'd: 'req,
        S: 'req;

    fn check<'req, 'd, Ranges: Copy + 'd>(
        head: Head<'req>,
        state: &'req S,
    ) -> ControlFlow<Self::Reply<'req, 'd, Ranges>, ()>
    where
        'd: 'req,
        S: 'req,
    {
        match G::check::<Ranges>(head, state) {
            ControlFlow::Break(reply) => ControlFlow::Break(Either::Left(reply)),
            ControlFlow::Continue(()) => match H::check::<Ranges>(head, state) {
                ControlFlow::Break(reply) => ControlFlow::Break(Either::Right(reply)),
                ControlFlow::Continue(()) => ControlFlow::Continue(()),
            },
        }
    }
}

impl<S> Guard<S> for () {
    type Egress<'d> = bound::AtMost<0>;
    type Reply<'req, 'd, Ranges: Copy + 'd>
        = core::convert::Infallible
    where
        'd: 'req,
        S: 'req;

    fn check<'req, 'd, Ranges: Copy + 'd>(
        _: Head<'req>,
        _: &'req S,
    ) -> ControlFlow<Self::Reply<'req, 'd, Ranges>, ()>
    where
        'd: 'req,
        S: 'req,
    {
        ControlFlow::Continue(())
    }
}
