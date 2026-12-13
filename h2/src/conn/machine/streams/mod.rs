use core::{convert::Infallible, num::NonZero, ops::ControlFlow};
use o3::{buffer::segments, mem};

use sark_core::http::{field, payload::response::status::Code};
use sark_core::{
    life::{self, owners},
    manifold::stream::Boundary,
};

use crate::{
    block::{Initial, Plan},
    conn::{
        self, Error,
        outputs::Full,
        registry::record::{Claim, Duplex},
    },
};

mod egress;
pub(crate) mod encode;
mod writer;

pub use egress::Egress;
pub use writer::Writer;
use writer::target;

type Admission<W, H> = Result<H, (W, Error)>;
type Staged = Option<ControlFlow<conn::DataBlock, conn::Sent>>;
type Published = Result<ControlFlow<Full, Staged>, Error>;
type Publication<W> = (W, Published);

#[repr(transparent)]
pub(crate) struct Idle<T>(T);

impl<'a, 'd, R: Initial> Idle<Egress<'a, 'd, R>> {
    pub(crate) fn acquire(out: Egress<'a, 'd, R>) -> Option<Self> {
        out.conn.egress.headers.is_idle().then_some(Self(out))
    }

    pub(crate) fn writer(self, key: crate::Key) -> Result<Idle<Writer<'a, 'd, R>>, Error> {
        Writer::new(self.0, key).map(Idle)
    }
}

impl<'a, 'd, R: Initial> Idle<Writer<'a, 'd, R>> {
    pub(crate) fn prepare<const TAIL: bool, S: field::Source>(
        self,
        source: S,
        boundary: Boundary,
    ) -> Admission<Writer<'a, 'd, R>, Writer<'a, 'd, R, true>> {
        self.0.prepare::<TAIL, _>(source, boundary)
    }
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

pub(crate) fn prepare_duo(
    out: Idle<Egress<'_, '_, Plan>>,
    key: crate::Key,
) -> Result<Claim<Duplex>, conn::Error> {
    let mut writer = out
        .writer(key)?
        .prepare::<false, _>(field::Response::new(Code::OK, ()), Boundary::More)
        .map_err(|failure| failure.1)?;
    Ok(writer.record.active().claim(key))
}

pub(crate) struct Inline {
    amount: NonZero<u16>,
    boundary: Boundary,
}

impl Inline {
    pub(crate) const fn amount(&self) -> NonZero<u16> {
        self.amount
    }
}

pub(crate) fn duplex<'d, K: Copy, M: life::Mode<K, crate::Key>>(
    out: Egress<'_, 'd, Plan>,
    key: crate::Key,
    parent: &mut Option<segments::raw::Data<'d, (), Infallible>>,
    boundary: Boundary,
    owner: &mut owners::Sink<'_, K, M>,
) -> Option<Result<conn::Sent, conn::Error>> {
    let source = mem::raw::Storage::select(parent).break_value()?;
    let mut writer = match Writer::new(out, key) {
        Ok(writer) => writer,
        Err(error) => return Some(Err(error)),
    };
    let sent = target::send::<false, _, _>(&mut writer, source, boundary, owner);
    if matches!(&sent, Ok(sent) if sent.blocked.is_none()) {
        writer.finish();
    }
    Some(sent)
}

pub(crate) fn unhold(out: Egress<'_, '_, Plan>, claim: Claim<Duplex>) {
    claim.settle(&mut out.conn.state.active_streams.store);
}
