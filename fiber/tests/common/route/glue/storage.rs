use core::array;
use std::time::Duration;

use dope::core::driver::{route::indices::SlotIndex, schedule::ready::node::owner};
use dope_test::harness::observe::VecCellExt as _;
use o3::base::num::Epoch;
use sark::core::http::payload::response::dispatch::{Stream, chunk::Chunk};
use sark_fiber::fiber::{IntoStream, IterStream};

use crate::common::{
    Yield,
    chunks::Chunks,
    h1::retained::{Failure, State},
    support::Fixed,
};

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

#[sark_fiber::handler]
pub(crate) fn sync_handler() -> Fixed<'d> {
    Fixed::ok(b"sync")
}

#[sark_fiber::handler]
pub(crate) async fn narrow_handler<'state>(state: &State<'state>, timer: Timer<'_>) -> Fixed<'d> {
    state.delay(timer, Duration::ZERO).await;
    Fixed::ok(b"narrow")
}

#[sark_fiber::handler]
pub(crate) async fn wide_handler<'state>(state: &State<'state>, timer: Timer<'_>) -> Fixed<'d> {
    let padding = [7u8; 256];
    state.delay(timer, Duration::ZERO).await;
    if padding != [7; 256] {
        state.0.push(Failure::Padding(padding.to_vec()));
    }
    Fixed::ok(b"wide")
}

#[sark_fiber::handler]
pub(crate) async fn held_handler<'state>(state: &State<'state>, timer: Timer<'_>) -> Fixed<'d> {
    state.delay(timer, Duration::from_secs(30)).await;
    Fixed::ok(b"held")
}

#[sark_fiber::handler]
pub(crate) fn stream_handler() -> Stream<IterStream<array::IntoIter<Chunk<'d>, 1>>> {
    [Chunk::from(b"stream")].into_stream()
}

#[sark_fiber::handler]
pub(crate) async fn parked() -> Stream<Chunks<Chunk<'d>>> {
    Yield::new().await;
    Stream::new(Some(Chunks::new([Chunk::from(b"held")], None).park(true)))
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
        GET "/held" => async stream(capacity = 1, body = discarded) parked,
        GET "/sibling" => async stream(capacity = 1, body = discarded) parked,
    }
}

pub const STREAM: &[u8] = b"GET /stream HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
pub const HELD: &[u8] = b"GET /held HTTP/1.1\r\nHost: x\r\n\r\n";
pub const SIBLING: &[u8] = b"GET /sibling HTTP/1.1\r\nHost: x\r\n\r\n";
pub const QUICK: &[u8] = b"GET /quick HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
