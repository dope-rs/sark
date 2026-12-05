pub mod common;

use common::fields::HEADERS;
use sark_h1::wire::{
    output::{Error, Headers},
    response::Context,
};
use sark_http::{
    h1::head::line::Version,
    payload::response::{Method, status::Code},
};

#[test]
fn phase_error() {
    for (method, status, expected) in [
        (
            Method::Other,
            Code::EARLY_HINTS,
            Error::Informational(Code::EARLY_HINTS),
        ),
        (Method::Connect, Code::OK, Error::Tunnel(Code::OK)),
        (
            Method::Connect,
            Code::NO_CONTENT,
            Error::Tunnel(Code::NO_CONTENT),
        ),
    ] {
        let headers = Headers {
            response: Context::new(method, Version::Eleven),
            ..HEADERS
        };
        assert!(matches!(headers.content(status), Err(actual) if actual == expected));
    }
}
