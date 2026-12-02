pub mod raw;

use crate::{
    Code,
    server::{input::Input, output::Phase},
};
use sark_h2::server::response::Pending;
use std::convert::Infallible;

#[repr(u8)]
pub enum State<'d, R, P: Iterator, C = Code, T = ()> {
    Input {
        route: R,
        input: Input<'d, T>,
    } = 0,
    Unary {
        pending: Pending<'d>,
        phase: Phase,
    } = 1,
    Stream {
        producer: P,
        item: Option<P::Item>,
        pending: Pending<'d>,
        phase: Phase,
    } = 2,
    Status {
        code: C,
        phase: Phase<Infallible>,
    } = 3,
}
