use std::{convert::Infallible, marker::PhantomData, ops};

use o3::buffer::resident::bound;

use sark_core::{
    body, decode, manifold,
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
    request,
};

use crate::server::service::Request;

/// A manual handler represented as the canonical protocol-neutral decoder.
pub struct Route<H, B> {
    pub(super) handler: H,
    bound: PhantomData<fn() -> B>,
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

impl<H, B> Route<H, B> {
    pub const fn new(handler: H) -> Self {
        Self {
            handler,
            bound: PhantomData,
        }
    }

    pub fn into_inner(self) -> H {
        self.handler
    }
}

impl request::Fields for Request<'static> {
    type Header = request::Discard;
    type RawHeaders = ();
    type Error = Infallible;

    fn prefix(_: &[u8]) -> request::Prefix<Self::Header> {
        request::Prefix::Miss(0)
    }
    fn slice(_: &[u8]) -> Option<Self::Header> {
        None
    }
    fn span(_: record::Span<'_>) -> Option<Self::Header> {
        None
    }
    fn set(
        _: &mut (),
        slot: Self::Header,
        _: &[u8],
        _: request::span::Span,
    ) -> Result<(), Infallible> {
        match slot {}
    }
}

impl route::Schema for Request<'static> {
    type Query = route::field::query::Discard;
    type RawParams = ();
    type Body = body::Segmented;
    type Head = packed::Decoded;
    type Frame = proof::Maybe;
    type View<'req, 'd, O: request::Source + 'req, B>
        = Request<'req, O, B>
    where
        'd: 'req;
}

impl<'d, B, Ranges: Copy + 'd> route::Project<'d, B, Ranges> for Request<'static> {
    type Error<'body> = Infallible;

    fn reject<'body>(error: Infallible) -> route::Reject {
        match error {}
    }

    fn try_view<'req, 'body: 'req, O: request::Source + 'req>(
        head: &'req Head<packed::Decoded<O>>,
        body: B,
    ) -> Result<Request<'req, O, B>, Infallible>
    where
        'd: 'body,
        B: 'body,
    {
        Ok(Request::new(head, body))
    }
}

mod raw {
    use super::*;

    impl<'d, H, B> decode::Decode<'d> for Route<H, B>
    where
        H: manifold::Route<
                H,
                Request = Request<'static>,
                Kind = sark_http::payload::response::dispatch::Sync,
                Stream<'d> = sark_http::payload::response::dispatch::Never,
            >,
        B: bound::Bound + 'd,
    {
        type Head = (Head<packed::Decoded>, Option<usize>);
        type Plan = rules::RetainRaw;
        type Cause = Infallible;
        type Egress = B;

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

    impl Fields {
        /// # Safety
        /// These ranges must have been scanned from this exact immutable head.
        unsafe fn bind(
            self,
            head: state::RetainedHead<packed::Decoded, state::Selected<rules::RetainRaw>>,
        ) -> Result<(Head<packed::Decoded>, Option<usize>), decode::HeadError> {
            let length = head
                .control()
                .content_length()
                .map(usize::try_from)
                .transpose()
                .map_err(|_| decode::HeadError::ContentLength(IntError::Overflow))?;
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
            Ok((head, length))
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
}
