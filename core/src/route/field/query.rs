use core::{borrow::Borrow, mem, ops};
use o3::buffer;
use sark_http::{
    h1::head::line,
    request::{
        RangeError,
        query::{Entries, Entry},
    },
};

use crate::route::Schema;

pub trait Fields<R: Schema> {
    type Input<L, V>;
    const READ: bool = true;

    fn parse_input<S: buffer::raw::Source>(
        headers: &mut R::RawHeaders,
        input: &Self::Input<line::Request<S>, line::Parts>,
    ) -> Result<(), R::Error>;

    fn parse_line<S: buffer::raw::Source, P: Borrow<line::Parts>>(
        headers: &mut R::RawHeaders,
        line: &line::Request<S, P>,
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
        R::Error: From<RangeError>,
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

    fn parse_input<S: buffer::raw::Source>(
        _: &mut R::RawHeaders,
        _: &line::Parts,
    ) -> Result<(), R::Error> {
        Ok(())
    }

    fn set<const WIRE: bool>(_: &mut R::RawHeaders, _: Entry<'_, WIRE>) -> Result<(), R::Error> {
        Ok(())
    }
}

const _: () = assert!(mem::size_of::<Discard>() == 0);
