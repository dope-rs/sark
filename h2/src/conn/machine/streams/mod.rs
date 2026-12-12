use crate::{block::Initial, conn, stream};
use sark_core::manifold::stream::Boundary;
use sark_http::field;
use std::num::NonZero;

mod egress;

use crate::{
    InlineData,
    conn::{Error, outputs::Full},
};
use core::ops::ControlFlow;

type Published = Result<ControlFlow<Full, InlineData>, Error>;
type Publication<W> = (W, Published);
pub mod raw;
mod writer;

pub use egress::Egress;
pub use writer::Writer;

pub(crate) fn admit<'a, 'd, R: Initial, const READY: bool>(
    output: Egress<'a, 'd, R>,
    key: stream::Key,
) -> Result<Writer<'a, 'd, R>, conn::Error> {
    if !READY && !output.conn.egress.headers.is_idle() {
        return Err(conn::Error::HeaderBusy);
    }
    Writer::new(output, key)
}

#[repr(transparent)]
#[derive(Clone, Copy)]
pub struct Limit(NonZero<usize>);

impl Limit {
    pub const MAX: Self = Self(NonZero::<usize>::MAX);
    pub const QUANTUM: Self = Self(NonZero::<usize>::MIN.saturating_add(64 * 1024 - 1));
}

const _: () = {
    assert!(size_of::<Limit>() == size_of::<usize>());
    assert!(size_of::<Option<Limit>>() == size_of::<usize>());
};

pub(crate) fn prepare<R: Initial, S: field::Source>(
    out: Egress<'_, '_, R>,
    key: stream::Key,
    source: S,
    boundary: Boundary,
) -> Result<(), conn::Error> {
    let writer = Writer::try_from((out, key))?;
    writer
        .prepare::<false, _>(source, boundary)
        .map(drop)
        .map_err(|failure| failure.1)
}
