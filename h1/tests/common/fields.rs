use std::cell::Cell;

use sark_core::{
    http::{
        field::{self, Lower},
        h1::head::line::Version,
        payload::response::{
            dispatch::route,
            headers::{self, Application},
        },
    },
    literal,
};
use sark_h1::wire::{output::Headers, response::Context};

pub const DATE: &[u8; 29] = b"Mon, 01 Jan 2026 00:00:00 GMT";
pub const RESPONSE: Context = Context::new(Version::Eleven);
pub const HEADERS: Headers<'static, ()> = Headers::new(DATE, RESPONSE);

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

const ENCODING: Lower<&[u8], Application> = literal!(Lower::try_header(b"content-encoding"));
pub const IDENTITY: field::Entry<'static, Application> =
    field::Entry::new(ENCODING, literal!(field::Value::try_bytes(b"identity")));
pub const GZIP: field::Entry<'static, Application> =
    field::Entry::new(ENCODING, literal!(field::Value::try_bytes(b"gzip")));

pub const GROUP_ENCODING: headers::Group<'static> = literal!(headers::Group::try_new(
    &[IDENTITY; 2],
    b"content-encoding: identity\r\ncontent-encoding: identity\r\n",
));

#[derive(Default)]
pub struct Counted(pub Cell<usize>);

impl field::Source<Application> for Counted {
    fn emit<'field, Out: field::Sink<'field, Application>>(
        &'field self,
        sink: Out,
    ) -> Result<Out, Out::Error> {
        self.0.set(self.0.get() + 1);
        sink.entry(field::Entry::new(
            literal!(Lower::try_header(b"x-actual")),
            literal!(field::Value::try_bytes(b"present")),
        ))
    }
}

pub struct Generated;

impl field::Source<Application> for Generated {
    fn emit<'field, Out: field::Sink<'field, Application>>(
        &'field self,
        sink: Out,
    ) -> Result<Out, Out::Error> {
        sink.generated(ENCODING, IDENTITY.value())
    }
}

pub struct Required;

impl route::PolicyOf for Required {
    type Stamp = <() as route::PolicyOf>::Stamp;
    const POLICY: route::Policy = route::Policy::new(route::Mode::RequiredGzip);
}

pub const COMPRESSED: Headers<'static, Required> = Headers::new(DATE, RESPONSE);
