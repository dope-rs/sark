use core::{mem, ops};

use crate::{
    request::{field, path},
    route::Schema,
};
pub use sark_http::request::{
    RangeError as Error,
    query::{Entries, Entry},
};

pub fn value<T: field::Path, const WIRE: bool>(entry: &Entry<'_, WIRE>) -> Result<T, field::Error> {
    let (bytes, start) = entry.value();
    // A nonempty wire field starts below its owner's u32 end. An empty final
    // value can begin exactly at that end, which has no packed Span.
    if !WIRE || bytes.is_empty() {
        entry.try_span().map_err(field::Error::Span)?;
    }
    T::parse(path::Capture::new(bytes, start))
}

pub trait Fields<R: Schema> {
    type Input<L, V>;
    const READ: bool = true;

    fn parse_input<S: o3::buffer::raw::Source>(
        headers: &mut R::RawHeaders,
        input: &Self::Input<
            sark_http::h1::head::line::Request<S>,
            sark_http::h1::head::line::Parts,
        >,
    ) -> Result<(), R::Error>;

    fn parse_line<
        S: o3::buffer::raw::Source,
        P: core::borrow::Borrow<sark_http::h1::head::line::Parts>,
    >(
        headers: &mut R::RawHeaders,
        line: &sark_http::h1::head::line::Request<S, P>,
    ) -> Result<(), R::Error> {
        if Self::READ
            && let Some(entries) = line.query()
        {
            Self::parse(headers, entries)?;
        }
        Ok(())
    }

    fn set<const WIRE: bool>(
        headers: &mut R::RawHeaders,
        entry: Entry<'_, WIRE>,
    ) -> Result<(), R::Error>;

    fn parse<const WIRE: bool>(
        headers: &mut R::RawHeaders,
        entries: Entries<'_, WIRE>,
    ) -> Result<(), R::Error> {
        if Self::READ {
            for entry in entries {
                Self::set(headers, entry)?;
            }
        }
        Ok(())
    }

    fn try_range(
        headers: &mut R::RawHeaders,
        bytes: &[u8],
        range: ops::Range<usize>,
    ) -> Result<(), R::Error>
    where
        R::Error: From<Error>,
    {
        if Self::READ {
            Self::parse(headers, Entries::try_new(bytes, range)?)?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub enum Discard {}

impl<R: Schema<Query = Self>> Fields<R> for Discard {
    type Input<L, V> = V;
    const READ: bool = false;

    fn parse_input<S: o3::buffer::raw::Source>(
        _: &mut R::RawHeaders,
        _: &sark_http::h1::head::line::Parts,
    ) -> Result<(), R::Error> {
        Ok(())
    }

    fn set<const WIRE: bool>(_: &mut R::RawHeaders, _: Entry<'_, WIRE>) -> Result<(), R::Error> {
        Ok(())
    }
}

const _: () = assert!(mem::size_of::<Discard>() == 0);
