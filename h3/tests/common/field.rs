use std::cell::Cell;

use sark_core::{
    http::{
        field::{self, Lower, Pseudo, Value},
        payload::response::headers::{Application, Fields, Group, Line},
    },
    literal,
};

const TEXT: field::Entry<'static, Application> = field::Entry::new(
    literal!(Lower::try_header(b"content-type")),
    literal!(Value::try_bytes(b"text/plain")),
);

pub struct Text;

impl Fields for Text {
    const FIELDS: Group<'static> =
        literal!(Group::try_new(&[TEXT], b"content-type: text/plain\r\n"));
    type Lines = Line<Self, 0>;
}

pub(crate) const REQUEST: [field::Entry<'_>; 4] = [
    literal!(entry(b":method", b"GET")),
    literal!(entry(b":scheme", b"https")),
    literal!(entry(b":authority", b"example.test")),
    literal!(entry(b":path", b"/")),
];

pub const CONNECT: [field::Entry<'_>; 2] = [
    literal!(entry(b":method", b"CONNECT")),
    literal!(entry(b":authority", b"origin.example:443")),
];
pub const EXTENDED: [field::Entry<'_>; 5] = [
    CONNECT[0],
    literal!(entry(b":protocol", b"websocket")),
    REQUEST[1],
    literal!(entry(b":authority", b"origin.example")),
    literal!(entry(b":path", b"/chat")),
];

/// Static request pseudo-fields followed by a literal uppercase field name.
pub const UPPERCASE: &[u8] = b"\x01\x17\x00\x00\xd1\xd7\x50\x0cexample.test\xc1\x21X\x01v";
pub const INVALID_PATH: &[u8] = b"x";

#[derive(Debug)]
pub struct Switching<S> {
    pub calls: Cell<usize>,
    pub first: S,
    pub next: S,
}

impl<S: field::Source> field::Source for Switching<S> {
    fn emit<'field, Out: field::Sink<'field>>(&'field self, sink: Out) -> Result<Out, Out::Error> {
        let calls = self.calls.get();
        self.calls.set(calls.saturating_add(1));
        if calls == 0 {
            self.first.emit(sink)
        } else {
            self.next.emit(sink)
        }
    }
}

/// Admits fixture bytes once; literal callers evaluate this at compile time.
pub(crate) const fn entry<'a>(
    name: &'a [u8],
    value: &'a [u8],
) -> Result<field::Entry<'a>, field::Error> {
    let value = match Value::try_bytes(value) {
        Ok(value) => value,
        Err(error) => return Err(error),
    };
    let pseudo = match name {
        b":method" => Pseudo::Method,
        b":scheme" => Pseudo::Scheme,
        b":authority" => Pseudo::Authority,
        b":path" => Pseudo::Path,
        b":protocol" => Pseudo::Protocol,
        b":status" => Pseudo::Status,
        _ => {
            let name = match Lower::try_bytes(name) {
                Ok(name) => name,
                Err(error) => return Err(error),
            };
            return Ok(field::Entry::new(name, value));
        }
    };
    Ok(field::Entry::pseudo(pseudo, value))
}
