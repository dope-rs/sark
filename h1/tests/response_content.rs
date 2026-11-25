pub mod common;

use common::fields::{DATE, RESPONSE};
use o3::buffer::write::{Sink as _, Slice};
use sark_h1::wire::{
    output::{Error, Headers, head::Pending},
    response::{self, Context, Writer},
};
use sark_http::{
    h1::head::{line::Version, response::{Date, Server}},
    payload::response::{Method, status::Code},
};

const HEADERS: Headers<'static> = Headers {
    value: DATE,
    dated: Date::Include,
    server: Server::Include,
    response: RESPONSE,
};

#[test]
fn bounded_overflow_preserves_output() {
    let mut bytes = [0; 128];
    let mut writer = Slice::new(&mut bytes);
    writer.write_slice(b"prior").expect("previous response");
    let mut head = Writer::exact(writer.reborrow());
    let result = Pending::try_place(&mut head, HEADERS, Code::OK, &(), usize::MAX);
    assert!(matches!(result, Err(Error::Wire(response::Error::PlanOverflow {
        current: 108, added: usize::MAX,
    }))));
    assert_eq!(writer.into_mut(), b"prior");
}

#[test]
fn phase_error() {
    for (method, status, expected) in [
        (Method::Other, Code::EARLY_HINTS, Error::Informational(Code::EARLY_HINTS)),
        (Method::Connect, Code::OK, Error::Tunnel(Code::OK)),
        (Method::Connect, Code::NO_CONTENT, Error::Tunnel(Code::NO_CONTENT)),
    ] {
        let headers = Headers {
            response: Context::new(method, Version::Eleven), ..HEADERS
        };
        assert!(matches!(headers.omission(status), Err(actual) if actual == expected));
    }
}
