use std::cell::Cell;

use sark_h1::{
    route,
    wire::{output::Headers, response::Context},
};
use sark_http::{
    field::{self, storage::Lower},
    h1::head::{
        line::Version,
        response::{Date, Server},
    },
    literal,
    payload::response::{
        Method,
        headers::{self, Application},
    },
};

pub const DATE: &[u8; 29] = b"Mon, 01 Jan 2026 00:00:00 GMT";
pub const RESPONSE: Context = Context::new(Method::Other, Version::Eleven);
pub const HEADERS: Headers<'static> = Headers {
    policy: route::Policy::new(route::Mode::Plain, Date::Include, Server::Include),
    value: Some(DATE),
    response: RESPONSE,
};
pub const ENCODED_BODY: [u8; 256] = [b'x'; 256];

pub const ENTRIES: [field::Entry<'static, Application>; 2] = [
    field::Entry::new(
        literal!(Lower::try_header(b"x-first")),
        literal!(field::Value::try_bytes(b"one")),
    ),
    field::Entry::new(
        literal!(Lower::try_header(b"x-second")),
        literal!(field::Value::try_bytes(b" two")),
    ),
];

pub const GROUP: headers::Group<'static> = literal!(headers::Group::try_new(
    &ENTRIES,
    b"x-first: one\r\nx-second:  two\r\n",
));

pub const IDENTITY: field::Entry<'static, Application> = field::Entry::new(
    literal!(Lower::try_header(b"content-encoding")),
    literal!(field::Value::try_bytes(b"identity")),
);

pub const GROUP_ENCODING: headers::Group<'static> = literal!(headers::Group::try_new(
    &[IDENTITY],
    b"content-encoding: identity\r\n",
));

pub struct Counted<'a> {
    pub emissions: &'a Cell<usize>,
}

impl field::Source<Application> for Counted<'_> {
    fn emit<'field, Out: field::Sink<'field, Application>>(
        &'field self,
        sink: Out,
    ) -> Result<Out, Out::Error> {
        self.emissions.set(self.emissions.get() + 1);
        sink.entry(field::Entry::new(
            literal!(Lower::try_header(b"x-actual")),
            literal!(field::Value::try_bytes(b"present")),
        ))
    }
}

pub struct Generated<'a> {
    pub name: Lower<&'a [u8], Application>,
    pub value: field::Value<&'a [u8]>,
}

pub const GENERATED_IDENTITY: Generated<'static> = Generated {
    name: literal!(Lower::try_header(b"content-encoding")),
    value: literal!(field::Value::try_bytes(b"identity")),
};

impl field::Source<Application> for Generated<'_> {
    fn emit<'field, Out: field::Sink<'field, Application>>(
        &'field self,
        sink: Out,
    ) -> Result<Out, Out::Error> {
        sink.generated(self.name, self.value)
    }
}
