use std::{convert::Infallible, fmt::Debug};

use sark_core::{
    http::method::Method,
    request::{Error, Form, Layout, RangeError, Source, Target, Unselected, query::Entries, span},
};
use sark_core::{
    request::{self, field::Value, frame::proof},
    route,
    route::field::query,
};

pub const WIRE: &[u8] = b"POST /items HTTP/1.1\r\n\r\nbody";
pub const HEAD_LEN: usize = WIRE.len() - 4;

pub const GUARDS: [(Method, Form, &[u8]); 3] = [
    (Method::CONNECT, Form::Authority, b"origin.example:443"),
    (Method::OPTIONS, Form::Asterisk, b"*"),
    (Method::CONNECT, Form::Extended, b"/tunnel"),
];

pub struct Schema;

impl Unselected for Schema {
    type Storage = ();
    type Failure = Infallible;
}

impl route::Schema for Schema {
    type Query = query::Discard;
    type RawParams = route::Captures<Self, 2>;
    const PATH_NAMES: &'static [&'static [u8]] = &[b"first", b"last"];
    type Body = ();
    type Frame = proof::Plan<2, 2, 2>;
    type Head = request::Wire;
    type View<'req, 'd, O: Source + 'req, B>
        = ()
    where
        'd: 'req;
}

impl Schema {
    pub fn try_layout(start: usize, len: usize) -> Result<Layout, Error> {
        let span = span::Span::checked(start, len)?;
        let target = Target::from_span(Form::Path, span)?;
        Ok(Layout::new(target, None, Some(span)))
    }

    pub fn try_values<T: Value + Eq + Debug>(fields: &[&[u8]]) -> Result<(), RangeError> {
        for &field in fields {
            let mut entries = Entries::try_new(field, 0..field.len())?;
            assert_eq!(
                T::take_query::<true, _, _, _>(entries.field(1)),
                T::parse(&field[2..], 2..field.len()),
            );
        }
        Ok(())
    }
}
