use std::time::Duration;

use dope_test::harness::observe::VecCellExt as _;
use o3::buffer::{segments, storage};
use sark_fiber::request::BodyLen;
use sark_http::{payload::response::status, request::Bytes};

use crate::common::h1::retained::{Failure, State};
use crate::common::route::body::OwnedReply;

#[sark_fiber::request]
pub struct SegmentedReq {
    #[raw_body]
    pub payload: Segments,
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
pub struct Borrowed<B> {
    pub status: status::Code,
    pub body: B,
}

#[sark_fiber::response(raw)]
pub struct HeldReply<'d> {
    pub status: status::Code,
    pub body: Bytes<'d>,
}

#[sark_fiber::handler]
pub(crate) fn sync_segments<'state, #[body] B>(
    request: SegmentedReq,
    state: &State<'state>,
) -> Borrowed<B> {
    let count = request.payload.count();
    let first = request.payload.segment(0);
    let second = request.payload.segment(1);
    let whole = request.payload.as_slice();
    let span = match (first, second) {
        (Some(first), Some(second)) if first.as_ptr_range().end == second.as_ptr() => {
            Some(first.as_ptr()..second.as_ptr_range().end)
        }
        _ => None,
    };
    if count != segments::Count::TWO
        || first != Some(b"abc".as_slice())
        || second != Some(b"defg".as_slice())
        || whole.is_some_and(|bytes| Some(bytes.as_ptr_range()) != span)
    {
        state.0.push(Failure::Segments {
            count,
            first: first.map(<[u8]>::to_vec),
            second: second.map(<[u8]>::to_vec),
            contiguous: whole.is_some(),
        });
    }
    Borrowed {
        status: status::Code::OK,
        body: request.payload,
    }
}

#[sark_fiber::handler]
pub(crate) async fn async_segments<'state>(
    request: SegmentedReq,
    state: &State<'state>,
    timer: Timer<'_>,
) -> OwnedReply {
    match request.payload {
        Some(payload) => {
            let count = payload.count().get();
            if count != 3 {
                state.0.push(Failure::Count {
                    expected: segments::Count::new(3),
                    actual: segments::Count::new(count),
                });
            }
            let pointers = (&payload)
                .into_iter()
                .map(|segment| segment.as_ptr())
                .collect::<Vec<_>>();
            state.delay(timer, Duration::from_millis(15)).await;
            let after = (&payload)
                .into_iter()
                .map(|segment| segment.as_ptr())
                .collect::<Vec<_>>();
            if pointers != after {
                state.0.push(Failure::Pointers(pointers, after));
            }
            let mut body = Vec::new();
            for segment in &payload {
                body.extend_from_slice(segment);
            }
            OwnedReply {
                status: status::Code::OK,
                body,
            }
        }
        None => {
            state.0.push(Failure::Count {
                expected: segments::Count::new(3),
                actual: segments::Count::new(0),
            });
            state.delay(timer, Duration::from_millis(15)).await;
            OwnedReply {
                status: status::Code::OK,
                body: Vec::new(),
            }
        }
    }
}

#[sark_fiber::handler]
pub(crate) async fn async_whole<'state>(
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
pub(crate) async fn async_json<'d, 'state>(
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
pub(crate) async fn async_discard<'state>(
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
pub(crate) fn discard(request: DiscardReq) -> OwnedReply {
    OwnedReply {
        status: status::Code::OK,
        body: request.len.len().to_string().into_bytes(),
    }
}

#[sark_fiber::handler]
#[max_body(super::wire::LARGE_BODY_LEN)]
pub(crate) fn large_discard(_request: DiscardReq) -> OwnedReply {
    OwnedReply {
        status: status::Code::OK,
        body: vec![b'x'; super::wire::LARGE_BODY_LEN],
    }
}

#[sark_fiber::handler]
pub(crate) fn fixed_echo<#[body] B>(request: WholeReq) -> OwnedReply {
    let len = request.payload.len();
    OwnedReply {
        status: status::Code::OK,
        body: request
            .payload
            .project(0, request.offset..len)
            .map(|body| body.as_ref().to_vec())
            .unwrap_or_default(),
    }
}

#[sark_fiber::handler]
#[max_body(5)]
pub(crate) fn limited(request: DiscardReq) -> OwnedReply {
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
        HEAD "/async/discard" => async(capacity = 8, body = discarded) async_discard,
        POST "/public/expect" => request(query) fixed_echo,
    }
}
