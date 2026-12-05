use std::cell::Cell;

use sark_h1::{
    route,
    wire::{output::Headers, response::Context},
};
use sark_http::{
    field,
    h1::head::{
        line::Version,
        response::{Date, Server},
    },
    payload::response::{Method, headers},
};

pub const DATE: &[u8; 29] = b"Mon, 01 Jan 2026 00:00:00 GMT";
pub const RESPONSE: Context = Context::new(Method::Other, Version::Eleven);
pub const HEADERS: Headers<'static> = Headers {
    policy: route::Policy::new(route::Mode::Plain, Date::Include, Server::Include),
    value: Some(DATE),
    response: RESPONSE,
};
pub const ENCODED_BODY: [u8; 256] = [b'x'; 256];

pub const ENTRIES: [headers::Entry<'static>; 2] = [
    headers::Entry::new(
        field::literal!(headers::Name::try_bytes(b"x-first")),
        field::literal!(field::Value::try_bytes(b"one")),
    ),
    headers::Entry::new(
        field::literal!(headers::Name::try_bytes(b"x-second")),
        field::literal!(field::Value::try_bytes(b" two")),
    ),
];

pub const GROUP: headers::Group<'static> = field::literal!(headers::Group::try_new(
    &ENTRIES,
    b"x-first: one\r\nx-second:  two\r\n",
));

pub const IDENTITY: headers::Entry<'static> = headers::Entry::new(
    field::literal!(headers::Name::try_bytes(b"content-encoding")),
    field::literal!(field::Value::try_bytes(b"identity")),
);

pub const GROUP_ENCODING: headers::Group<'static> = field::literal!(headers::Group::try_new(
    &[IDENTITY],
    b"content-encoding: identity\r\n",
));

pub struct Counted<'a> {
    pub emissions: &'a Cell<usize>,
}

impl field::Source<headers::Application> for Counted<'_> {
    fn emit<'field, Out: field::Sink<'field, headers::Application>>(
        &'field self,
        sink: Out,
    ) -> Result<Out, Out::Error> {
        self.emissions.set(self.emissions.get() + 1);
        sink.entry(headers::Entry::new(
            field::literal!(headers::Name::try_bytes(b"x-actual")),
            field::literal!(field::Value::try_bytes(b"present")),
        ))
    }
}

pub struct Generated<'a> {
    pub name: headers::Name<&'a [u8]>,
    pub value: field::Value<&'a [u8]>,
}

pub const GENERATED_IDENTITY: Generated<'static> = Generated {
    name: field::literal!(headers::Name::try_bytes(b"content-encoding")),
    value: field::literal!(field::Value::try_bytes(b"identity")),
};

impl field::Source<headers::Application> for Generated<'_> {
    fn emit<'field, Out: field::Sink<'field, headers::Application>>(
        &'field self,
        sink: Out,
    ) -> Result<Out, Out::Error> {
        sink.generated(self.name, self.value)
    }
}
