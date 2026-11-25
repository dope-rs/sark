use std::mem;

use crate::exchange::request::Encoded;

pub(crate) struct Prepared<R> {
    route: R,
    encoded: Encoded,
}

impl<R> Prepared<R> {
    pub(crate) const fn new(route: R, encoded: Encoded) -> Self {
        Self { route, encoded }
    }

    pub(crate) const fn route(&self) -> &R {
        &self.route
    }

    pub(crate) fn into_parts(self) -> (R, Encoded) {
        (self.route, self.encoded)
    }
}

const _: () = assert!(mem::size_of::<Option<Prepared<()>>>() == mem::size_of::<Prepared<()>>());
