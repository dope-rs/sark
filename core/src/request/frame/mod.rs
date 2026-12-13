use sark_http::request::span::Span;

pub mod capture;
#[doc(hidden)]
pub mod proof;
mod seal;

pub(super) use seal::Seal;

pub struct Fields<T, const N: usize> {
    values: T,
    spans: [Option<Span>; N],
}

impl<T, const N: usize> Fields<T, N> {
    pub const fn new(values: T, spans: [Option<Span>; N]) -> Self {
        Self { values, spans }
    }
}
