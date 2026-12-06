pub(in crate::server) mod admit;
pub(in crate::server) mod finish;
pub(in crate::server) mod guard;
pub(in crate::server) mod reject;
pub(in crate::server) mod seed;
pub(in crate::server) mod start;
pub(in crate::server) mod write;

use sark_core::{
    body::{admit::Open, flow},
    decode,
};
use std::convert::Infallible;

type Buffered<'d, T, H, C, Prefix, Phase = Open, A = <C as flow::raw::Buffer<'d>>::Credit> =
    decode::raw::Buffered<
        T,
        H,
        flow::raw::Receiver<'d, C, Infallible, Infallible, Phase, A>,
        Prefix,
    >;
