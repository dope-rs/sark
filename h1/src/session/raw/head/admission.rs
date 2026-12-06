use sark_http::{
    h1::{field, head::request::Fields},
    request,
};

pub struct Scanned<H, P, A> {
    pub end: field::End,
    pub fields: H,
    pub params: P,
    pub permit: A,
    pub canonical: Fields,
}

pub struct Parsed<O, H, P> {
    pub origin: O,
    pub end: field::End,
    pub layout: request::Layout,
    pub params: P,
    pub fields: H,
}

pub struct RequestScope<'a, R, T, L> {
    pub(in crate::session) state: *mut R,
    pub(in crate::session) turn: *mut T,
    pub(in crate::session) life: &'a mut L,
}

impl<'a, R, T, L> RequestScope<'a, R, T, L> {
    pub fn new(state: *mut R, turn: &'a mut T, life: &'a mut L) -> Self {
        Self { state, turn, life }
    }
}

pub struct Resources<'env, 'quota, S, D, G, P, const Q: usize> {
    pub app: &'env S,
    pub date: D,
    pub gzip: G,
    pub stream: P,
    pub quota: [&'quota mut u32; Q],
}

pub struct Consumption<'cursor, 'fresh, W> {
    pub(in crate::session) input: *mut crate::Cursor<'cursor, 'fresh>,
    pub wire: W,
    pub consumed: usize,
    pub discard: usize,
}
