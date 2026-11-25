use std::time::Duration;

use dope_test::harness::observe::VecCellExt as _;
use o3::buffer::{segments, storage};
use sark_core::{request::raw, route::{Own, Schema}};
use sark_fiber::request::BodyLen;
use sark_http::{
    payload::response::{Body as _, status},
    request::{self, Bytes, body},
};

use crate::common::retained::{Failure, State};
use crate::common::route::body::OwnedReply;

#[sark_fiber::request]
pub struct SegmentedReq {
    #[raw_body]
    pub payload: owned::Segments,
    #[body_len]
    pub len: BodyLen,
}

#[sark_fiber::request]
pub struct WholeReq {
    #[query("offset", default = "0")]
    pub offset: usize,
    #[raw_body]
    pub payload: Shared,
}

impl<'d> WholeReq<'d> {
    pub fn try_builder(id: request::Id<'d>) -> Result<
        WholeReqTaskBuilder<'d>, <WholeReq<'static> as Own>::Error<'d>,
    > {
        let head = <<WholeReq<'static> as Schema>::Head as raw::Read<WholeReq<'static>>>
            ::read::<storage::Shared>(Default::default());
        WholeReq::start_stream(head, id)
    }
}

impl<'d> SegmentedReq<'d> {
    pub fn try_builder(id: request::Id<'d>) -> Result<
        SegmentedReqTaskBuilder<'d>, <SegmentedReq<'static> as Own>::Error<'d>,
    > {
        let head = <<SegmentedReq<'static> as Schema>::Head as raw::Read<SegmentedReq<'static>>>
            ::read::<storage::Shared>(Default::default());
        SegmentedReq::start_stream(head, id)
    }
}

#[sark_json::json(ordered)]
pub struct JsonPayload {
    pub value: storage::Shared,
}

#[sark_fiber::request(ordered)]
#[json_body(JsonPayload)]
pub struct JsonReq {}

#[sark_fiber::request]
pub struct DiscardReq {
    #[body_len]
    pub len: BodyLen,
}

#[sark_fiber::response(raw)]
pub struct Borrowed<'req, 'd> {
    pub status: status::Code,
    pub body: body::Ref<'req, 'd>,
}

#[sark_fiber::response(raw)]
pub struct HeldReply<'d> {
    pub status: status::Code,
    pub body: Bytes<'d>,
}

#[sark_fiber::handler]
pub fn sync_segments<'state>(request: SegmentedReq, state: &State<'state>) -> Borrowed<'req, 'd> {
    if request.payload.count() != segments::Count::TWO
        || request.payload.segment(0) != Some(b"abc".as_slice())
        || request.payload.segment(1) != Some(b"defg".as_slice())
        || request.payload.as_slice().is_some()
    {
        state.0.push(Failure::Segments {
            count: request.payload.count(),
            first: request.payload.segment(0).map(<[u8]>::to_vec),
            second: request.payload.segment(1).map(<[u8]>::to_vec),
            contiguous: request.payload.as_slice().is_some(),
        });
    }
    Borrowed {
        status: status::Code::OK,
        body: request.payload,
    }
}

#[sark_fiber::handler]
pub async fn async_segments<'state>(
    request: SegmentedReq,
    state: &State<'state>,
    timer: Timer<'_>,
) -> OwnedReply {
    if request.payload.count() != segments::Count::new(3) {
        state.0.push(Failure::Count {
            expected: segments::Count::new(3),
            actual: request.payload.count(),
        });
    }
    let pointers = request
        .payload
        .segments()
        .map(|segment| segment.as_ptr())
        .collect::<Vec<_>>();
    state.delay(timer, Duration::from_millis(15)).await;
    let after = request
        .payload
        .segments()
        .map(|segment| segment.as_ptr())
        .collect::<Vec<_>>();
    if pointers != after {
        state.0.push(Failure::Pointers(pointers, after));
    }
    let mut body = Vec::new();
    for segment in request.payload.segments() {
        body.extend_from_slice(segment);
    }
    OwnedReply {
        status: status::Code::OK,
        body,
    }
}

#[sark_fiber::handler]
pub async fn async_whole<'state>(
    request: WholeReq,
    state: &State<'state>,
    timer: Timer<'_>,
) -> OwnedReply {
    let pointer = request.payload.as_slice().as_ptr();
    state.delay(timer, Duration::from_millis(15)).await;
    state.pointer(pointer, request.payload.as_slice().as_ptr());
    OwnedReply {
        status: status::Code::OK,
        body: request.payload.as_slice().to_vec(),
    }
}

#[sark_fiber::handler]
pub async fn async_json<'d, 'state>(
    request: JsonReq,
    state: &State<'state>,
    timer: Timer<'_>,
) -> HeldReply<'d> {
    let pointer = request.body.value.as_slice().as_ptr();
    state.delay(timer, Duration::from_millis(15)).await;
    state.pointer(pointer, request.body.value.as_slice().as_ptr());
    HeldReply {
        status: status::Code::OK,
        body: request.body.value.into_inner(),
    }
}

#[sark_fiber::handler]
pub async fn async_discard<'state>(
    request: DiscardReq,
    state: &State<'state>,
    timer: Timer<'_>,
) -> OwnedReply {
    state.delay(timer, Duration::from_millis(5)).await;
    OwnedReply {
        status: status::Code::OK,
        body: request.len.len().to_string().into_bytes(),
    }
}

#[sark_fiber::handler]
pub fn discard(request: DiscardReq) -> OwnedReply {
    OwnedReply {
        status: status::Code::OK,
        body: request.len.len().to_string().into_bytes(),
    }
}

#[sark_fiber::handler]
#[max_body(super::wire::LARGE_BODY_LEN)]
pub fn large_discard(_request: DiscardReq) -> OwnedReply {
    OwnedReply {
        status: status::Code::OK,
        body: vec![b'x'; super::wire::LARGE_BODY_LEN],
    }
}

#[sark_fiber::handler]
pub fn fixed_echo(request: WholeReq) -> OwnedReply {
    OwnedReply {
        status: status::Code::OK,
        body: request
            .payload
            .get(request.offset..)
            .unwrap_or_default()
            .to_vec(),
    }
}

#[sark_fiber::handler]
#[max_body(5)]
pub fn limited(request: DiscardReq) -> OwnedReply {
    OwnedReply {
        status: status::Code::OK,
        body: request.len.len().to_string().into_bytes(),
    }
}

sark_fiber::define_route! {
    pub ChunkedDispatch<'state>: State<'state> => {
        POST "/sync" => sync_segments,
        POST "/async/segments" => async(capacity = 8, body = segmented) async_segments,
        POST "/async/contiguous" => request(query) async(capacity = 8, body = contiguous) async_whole,
        POST "/async/json" => async(capacity = 8, body = json) async_json,
        POST "/inspect" => request(header) async(capacity = 1, body = discarded) crate::common::route::glue::empty::inspect,
        POST "/async/discard" => async(capacity = 8, body = discarded) async_discard,
        POST "/discard" => discard,
        POST "/discard/large" => large_discard,
        POST "/expect" => request(query) fixed_echo,
        POST "/limited" => limited,
        GET "/ping" => crate::common::route::body::ping,
        POST "/public/expect" => request(query) fixed_echo,
    }
}
