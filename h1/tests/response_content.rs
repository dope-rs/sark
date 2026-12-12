pub mod common;

use common::fields;
use sark_h1::wire::output::{Error, Headers};
use sark_http::payload::response::{Method, dispatch::route::Mounted, status::Code};

#[test]
fn phase_error() {
    assert_eq!(
        fields::HEADERS.content(Code::EARLY_HINTS),
        Err(Error::Informational(Code::EARLY_HINTS))
    );
    let headers =
        Headers::<Mounted<(), { Method::Connect as u8 }>>::new(fields::DATE, fields::RESPONSE);
    for status in [Code::OK, Code::NO_CONTENT] {
        assert_eq!(headers.content(status), Err(Error::Tunnel(status)));
    }
}
