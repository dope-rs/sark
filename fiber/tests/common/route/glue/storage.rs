use core::array;
use std::time::Duration;

use dope::core::driver::{route::indices::SlotIndex, schedule::ready::task::owner};
use dope_test::harness::observe::VecCellExt as _;
use o3::base::num::Epoch;
use sark::http::payload::response::dispatch::{Stream, chunk::Chunk};
use sark_fiber::fiber::{IntoStream, IterStream};
use sark_http::payload::{fixed, response::status};

use crate::common::h1::retained::{Failure, State};

#[derive(Clone, Copy)]
pub struct Domain;

impl owner::Source for Domain {
    type Identity = Self;
}

impl owner::Identity for Domain {
    fn parts(self) -> (owner::Lane, owner::Generation) {
        (
            SlotIndex::ZERO.into(),
            owner::Generation::from_route(Epoch::INITIAL),
        )
    }
}

#[sark_fiber::response(raw)]
pub struct Output<'d> {
    pub status: status::Code,
    pub body: fixed::Body<'d>,
}

#[sark_fiber::handler]
pub(crate) fn sync_handler() -> Output<'d> {
    Output {
        status: status::Code::OK,
        body: fixed::Body::new(b"sync"),
    }
}

#[sark_fiber::handler]
pub(crate) async fn narrow_handler<'state>(state: &State<'state>, timer: Timer<'_>) -> Output<'d> {
    state.delay(timer, Duration::ZERO).await;
    Output {
        status: status::Code::OK,
        body: fixed::Body::new(b"narrow"),
    }
}

#[sark_fiber::handler]
pub(crate) async fn wide_handler<'state>(state: &State<'state>, timer: Timer<'_>) -> Output<'d> {
    let padding = [7u8; 256];
    state.delay(timer, Duration::ZERO).await;
    if padding != [7; 256] {
        state.0.push(Failure::Padding(padding.to_vec()));
    }
    Output {
        status: status::Code::OK,
        body: fixed::Body::new(b"wide"),
    }
}

#[sark_fiber::handler]
pub(crate) async fn held_handler<'state>(state: &State<'state>, timer: Timer<'_>) -> Output<'d> {
    state.delay(timer, Duration::from_secs(30)).await;
    Output {
        status: status::Code::OK,
        body: fixed::Body::new(b"held"),
    }
}

#[sark_fiber::handler]
pub(crate) fn stream_handler() -> Stream<IterStream<array::IntoIter<Chunk<'d>, 1>>> {
    [Chunk::from(b"stream")].into_stream()
}

sark_fiber::define_route! {
    pub GlobalBudgetApp<'state>: State<'state> => {
        GET "/held" => async(capacity = global, body = discarded) held_handler,
        GET "/quick" => async(capacity = global, body = discarded) narrow_handler,
        GET "/stream" => stream(capacity = global) stream_handler,
        POST "/json" => async(capacity = global, body = json) crate::common::route::chunked::apps::async_json,
    }
}

sark_fiber::define_route! {
    pub MixedStorageApp<'state>: State<'state> => {
        GET "/sync" => sync_handler,
        GET "/narrow" => async(capacity = 1, body = discarded) narrow_handler,
        GET "/wide" => async(capacity = 3, body = discarded) wide_handler,
        GET "/stream" => stream(capacity = 2) stream_handler,
    }
}

pub const STREAM: &[u8] = b"GET /stream HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
pub const HELD: &[u8] = b"GET /held HTTP/1.1\r\nHost: x\r\n\r\n";
pub const QUICK: &[u8] = b"GET /quick HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
