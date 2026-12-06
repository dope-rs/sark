use sark_client::{
    Error, Safety,
    protocol::redirect::{self, Machine, State},
};
use sark_http::{method::Method, payload::response::status, uri::target};

pub mod common;
use common::redirect::{BAD_UTF8, INVALID};

#[test]
fn rejects_erased_errors() {
    let base = target::Target::parse("https://example.test/root").expect("base");
    for (location, expected) in INVALID {
        assert!(matches!(
            State::new(1, &base, location),
            Err(Error::Redirect(redirect::Error::Uri(target::Error::Origin(error))))
                if error == expected
        ));
        let request = Machine::new(1, &base, "/start", Method::GET, &[]).expect("request");
        let failure = request
            .response(
                status::Code::FOUND,
                format!("Location: {location}\r\n").as_bytes(),
            )
            .err()
            .expect("invalid location");
        assert!(matches!(
            failure.cause(),
            Error::Redirect(redirect::Error::Uri(target::Error::Origin(error)))
                if *error == expected
        ));
        assert_eq!(failure.safety(), Safety::PossiblyCommitted);
    }
}

#[test]
fn location_utf8_error() {
    let base = target::Target::parse("https://example.test/root").expect("base");
    for (fields, offset) in [(b"".as_slice(), None), (BAD_UTF8, Some(6))] {
        let request = Machine::new(1, &base, "/start", Method::GET, &[]).expect("request");
        let failure = request
            .response(status::Code::FOUND, fields)
            .err()
            .expect("invalid location");
        let expected = match offset {
            None => matches!(failure.cause(), Error::Redirect(redirect::Error::Location)),
            Some(at) => {
                matches!(failure.cause(), Error::Redirect(redirect::Error::LocationUtf8(error))
                if error.valid_up_to() == at && error.error_len() == Some(1))
            }
        };
        assert!(expected, "exact location error");
        assert_eq!(failure.safety(), Safety::PossiblyCommitted);
    }
}
