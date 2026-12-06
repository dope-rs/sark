//! Synchronous handlers compiled into the canonical HTTP/2 router path.

use crate::server::Connection;
use o3::buffer::segments;
use sark_core::{
    body::{self, admit, flow},
    decode,
};
use std::convert::Infallible;

pub mod raw;
mod request;
mod sealed;

pub use request::Request;
pub use sealed::route::Route;

type Fields = super::RequestHead<Request>;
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
type Product<B> = decode::raw::Buffered<raw::Phase, Fields, B, ()>;
