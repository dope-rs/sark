//! Synchronous handlers compiled into the canonical HTTP/2 router path.

use crate::conn::machine;
use o3::buffer::{resident, segments, storage::Shared};
use sark_core::{
    body::{self, admit, flow},
    decode::incoming,
    request::Head,
};
use sark_http::field::metadata::{
    packed,
    section::{rules, storage::Bytes},
};
use std::convert::Infallible;

pub mod raw;
mod request;
mod route;
mod select;

pub use request::Request;
pub use route::Route;

type Fields = Head<packed::Decoded<Bytes>>;
type BytesBody<'d> = segments::raw::Data<'d, Infallible, Infallible>;
type Open<'d> = flow::raw::Receiver<'d, body::Segmented, Infallible, Infallible>;
type Ready<'d> = flow::raw::Receiver<
    'd,
    body::Segmented,
    Infallible,
    Infallible,
    admit::Buffered,
    <body::Segmented as flow::raw::Buffer<'d>>::Parts,
>;
type Product<B> = incoming::raw::Buffered<raw::Phase, Fields, B, ()>;
type Connection<'d, F, E> = machine::Connection<
    'd,
    crate::ServerRole,
    F,
    Shared<resident::State<'d>>,
    rules::RejectPush,
    E,
>;
