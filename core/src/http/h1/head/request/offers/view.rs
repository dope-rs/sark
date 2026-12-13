use std::num::NonZero;

use o3::buffer::{
    storage,
    write::{self, Commit, SpareExt as _, consume},
};
use offers::{Iter, Owned};

use crate::http::h1::head::request::{Route, offers, sealed};

#[derive(Clone, Copy)]
pub(in crate::http::h1::head::request) enum Source<'a> {
    /// A field section the head parser admitted: every line has a colon and CRLF.
    Head(&'a [u8]),
    Compact(&'a [u8]),
}

pub struct View<'a, B = NonZero<u32>> {
    source: Source<'a>,
    bound: B,
}

impl<'a> View<'a> {
    pub fn from_route(route: Route<&'a [u8]>) -> Option<Self> {
        let (bytes, bound) = sealed::upgrade(route)?;
        Some(Self {
            source: Source::Head(bytes),
            bound,
        })
    }

    pub fn retain(self) -> Result<Owned, storage::BuildError<consume::Error>> {
        let mut bytes = storage::Owned::try_with(self.bound.get() as usize)?;
        let mut out = bytes.spare();
        self.write_into(&mut out)
            .map_err(storage::BuildError::Build)?;
        Commit::commit(out);
        let bytes = storage::Exact::try_from(bytes).map_err(storage::BuildError::Length)?;
        Ok(Owned { bytes })
    }
}

impl<'a> From<Source<'a>> for View<'a, ()> {
    fn from(source: Source<'a>) -> Self {
        Self { source, bound: () }
    }
}

impl<'a, B> View<'a, B> {
    pub(in crate::http::h1) fn values(self) -> Iter<'a> {
        Iter::new(self.source)
    }

    pub(in crate::http::h1::head::request) fn write_into<W: write::Sink>(
        &self,
        out: &mut W,
    ) -> Result<(), W::Error> {
        if let Source::Compact(bytes) = self.source {
            return out.write_slice(bytes);
        }
        let mut first = true;
        for value in Iter::new(self.source) {
            if !first {
                out.write_byte(0)?;
            }
            out.write_slice(value)?;
            first = false;
        }
        Ok(())
    }
}
