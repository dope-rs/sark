use std::{convert::Infallible, ops};

use sark_core::{
    body::{self, admit::Length},
    decode,
    manifold,
    request::{BindError, Head, frame::proof},
    route,
};
use sark_http::{
    field::{
        metadata::{
            map::record,
            packed,
            section::{rules, state},
        },
        text::IntError,
    },
    request::{self, body::Ref},
};

use crate::server::service::{Handler, Request};

/// A manual handler represented as the canonical protocol-neutral decoder.
pub struct Route<H> {
    pub(super) handler: H,
}

#[derive(Default)]
struct Fields {
    path: Option<Path>,
    authority: Option<ops::Range<usize>>,
    host: Option<ops::Range<usize>>,
}

enum Path {
    Asterisk {
        range: ops::Range<usize>,
    },
    Origin {
        range: ops::Range<usize>,
        route_len: usize,
    },
}

impl<H> Route<H> {
    pub const fn new(handler: H) -> Self {
        Self { handler }
    }

    pub fn into_inner(self) -> H {
        self.handler
    }
}

impl<'d, H: Handler> decode::Decode<'d> for Route<H> {
    type Head = (Head<packed::Decoded>, body::admit::Plan);
    type Plan = rules::RetainRaw;
    type Cause = Infallible;
    type Error<'req> = Infallible;
    type Egress = H::Egress<'d>;

    fn reject<'req>(error: Self::Error<'req>) -> route::Reject {
        match error {}
    }

    fn try_full(
        &self,
        head: state::RetainedHead<packed::Decoded, state::Selected<Self::Plan>>,
    ) -> Result<Self::Head, decode::HeadError> {
        self.try_head(head)
    }

    fn try_head(
        &self,
        head: state::RetainedHead<packed::Decoded, state::Selected<Self::Plan>>,
    ) -> Result<Self::Head, decode::HeadError> {
        let fields = Fields::scan(head.fields());
        // SAFETY: fields was scanned from this exact immutable native head.
        unsafe { fields.bind(head) }
    }
}

impl<H: Handler> manifold::Route<H> for Route<H> {
    type Request = Self;
    type Kind = sark_http::payload::response::dispatch::Sync;
    type Stream<'d> = sark_http::payload::response::dispatch::Never;
    type Response<'req, 'd> = H::Output<'req, 'd>
    where
        H: 'req,
        'd: 'req;

    fn invoke<'req, 'd, 'state>(
        request: <Self::Request as route::Project>::View<'req, 'd>,
        state: &'state H,
    ) -> Self::Response<'req, 'd>
    where
        'state: 'req,
        'd: 'req,
    {
        state.handle(request)
    }
}

impl<H> request::Fields for Route<H> {
    type Header = request::Discard;
    type RawHeaders = ();
    type Error = Infallible;

    fn prefix(_: &[u8]) -> request::Prefix<Self::Header> { request::Prefix::Miss(0) }
    fn slice(_: &[u8]) -> Option<Self::Header> { None }
    fn span(_: record::Span<'_>) -> Option<Self::Header> { None }
    fn set(_: &mut (), slot: Self::Header, _: &[u8], _: request::span::Span)
        -> Result<(), Infallible>
    {
        match slot {}
    }
}

impl<H> route::Schema for Route<H> {
    type Query = route::field::query::Discard;
    type RawParams = ();
    type Body = body::Segmented;
    type Head = packed::Decoded;
    type Frame = proof::Maybe;
}

impl<H> route::Project for Route<H> {
    type Error<'req> = Infallible;
    type View<'req, 'd> = Request<'req, 'd> where 'd: 'req;

    fn reject<'req>(error: Infallible) -> route::Reject { match error {} }

    fn try_view<'req, 'head: 'req, 'body: 'req, 'd: 'body>(
        head: &'req Head<packed::Decoded<&'head [u8]>>,
        body: Ref<'body, 'd>,
    ) -> Result<Self::View<'req, 'd>, Infallible> {
        Ok(Request::new(head, body))
    }
}

impl Fields {
    /// # Safety
    /// These ranges must have been scanned from this exact immutable head.
    unsafe fn bind(
        self,
        head: state::RetainedHead<packed::Decoded, state::Selected<rules::RetainRaw>>,
    ) -> Result<(Head<packed::Decoded>, body::admit::Plan), decode::HeadError> {
        let length = head
            .framing()
            .and_then(|framing| framing.content_length())
            .map(usize::try_from)
            .transpose()
            .map_err(|_| decode::HeadError::ContentLength(IntError::Overflow))?;
        let body = body::admit::Plan::new(
            body::admit::Retention::Retained, usize::MAX, Length::from_option(length),
        );
        let (path, path_len) = match self.path {
            Some(Path::Asterisk { range }) => (Some(range), None),
            Some(Path::Origin {
                range,
                route_len: len,
            }) => (Some(range), Some(len)),
            None => (None, None),
        };
        // SAFETY: scan obtained every range from this exact native RetainRaw
        // head's immutable field iteration. The original owner and control
        // remain together until this conversion consumes them.
        let bound = unsafe {
            request::raw::Bind::try_bind(head, path, path_len, self.authority, self.host)
        }
        .map_err(|error| decode::HeadError::Bind(BindError::Layout(error)))?;
        let head = Head::try_bound(bound).map_err(decode::HeadError::Bind)?;
        Ok((head, body))
    }

    fn scan(fields: &packed::Decoded) -> Self {
        let mut ranges = Self::default();
        for (field, range) in fields.ranges() {
            match field.name {
                b":path" => {
                    let path = if field.value == b"*" {
                        Path::Asterisk { range }
                    } else {
                        Path::Origin {
                            range,
                            route_len: field
                                .value
                                .iter()
                                .position(|byte| *byte == b'?')
                                .unwrap_or(field.value.len()),
                        }
                    };
                    ranges.path = Some(path);
                }
                b":authority" => ranges.authority = Some(range),
                b"host" => ranges.host = Some(range),
                _ => {}
            }
        }
        ranges
    }
}
