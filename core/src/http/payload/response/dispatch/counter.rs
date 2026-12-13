use crate::http::payload::response::dispatch::{Polled, Sync};

pub trait Counter<K> {}

impl<S> Counter<Sync> for S {}
impl<S, const KNOWN: bool> Counter<Polled<KNOWN>> for S {}
