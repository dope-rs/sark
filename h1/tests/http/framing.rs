use core::num::NonZero;
use sark_core::http::{
    h1::{
        field,
        framing::{
            self, Empty, Error, Fields, Message, Outcome, RequestBody, ResponseBody, Transfer,
        },
        switch,
    },
    payload::response::Method::{Connect, Head, Other},
};

#[test]
fn fields_transaction() {
    let fields = Fields::default().try_length(b" 42\t").expect("length");
    assert!(fields.try_set(7) == Err(field::Error::DuplicateContentLength));
    assert!(fields.finish() == Message::new(Some(42), Transfer::None));

    let coding = Fields::default()
        .try_coding(b"gzip; level=9")
        .expect("gzip");
    let coding = coding.try_coding(b"chunked").expect("chunked");
    assert_eq!(coding.finish().request(), Ok(RequestBody::Chunked));

    let length = Fields::default().try_length(b"4").expect("length");
    let chunked = Fields::default().try_coding(b"chunked").expect("chunked");
    let conflict = field::Error::ContentLengthWithTransferEncoding;
    assert_eq!(length.try_coding(b"chunked").err(), Some(conflict));
    assert_eq!(
        length.finish().request(),
        Ok(RequestBody::Fixed(NonZero::new(4).expect("positive")))
    );
    assert_eq!(chunked.try_length(b"4").err(), Some(conflict));
    assert!(chunked.finish().response(Other, 200) == Ok(ResponseBody::Chunked));
    assert_eq!(
        chunked.try_coding(b"gzip").err(),
        Some(field::Error::InvalidTransferEncoding(
            field::value::Error::InvalidOrdering
        ))
    );
    assert_eq!(chunked.finish().request(), Ok(RequestBody::Chunked));
}

#[test]
fn request_boundary() {
    let fixed = RequestBody::Fixed(NonZero::new(7).expect("positive"));
    let conflict = Error::ContentLengthWithTransferEncoding;
    let unframed = Error::UnframedRequestTransferEncoding;
    for (length, transfer, expected) in [
        (None, Transfer::None, Ok(RequestBody::Empty)),
        (Some(7), Transfer::None, Ok(fixed)),
        (None, Transfer::Chunked, Ok(RequestBody::Chunked)),
        (None, Transfer::Other, Err(unframed)),
        (Some(7), Transfer::Chunked, Err(conflict)),
    ] {
        assert_eq!(Message::new(length, transfer).request(), expected);
    }
}

#[test]
fn response_boundary() {
    let none = Message::new(None, Transfer::None);
    let fixed = Message::new(Some(7), Transfer::None);
    let zero = Message::new(Some(0), Transfer::None);
    let chunked = Message::new(None, Transfer::Chunked);
    let conflict = Message::new(Some(7), Transfer::Chunked);
    let invalid = Err(Error::ForbiddenResponseFraming);
    for (method, status, message, expected) in [
        (Head, 200, fixed, Ok(ResponseBody::None)),
        (Other, 200, fixed, Ok(ResponseBody::Fixed(7))),
        (Other, 200, chunked, Ok(ResponseBody::Chunked)),
        (Other, 200, none, Ok(ResponseBody::UntilEof)),
        (Other, 304, fixed, Ok(ResponseBody::None)),
        (Other, 204, fixed, invalid),
        (Other, 205, fixed, invalid),
        (Other, 205, zero, Ok(ResponseBody::Empty(Empty::Fixed))),
        (Other, 205, chunked, Ok(ResponseBody::Empty(Empty::Chunked))),
        (Other, 205, none, Ok(ResponseBody::Empty(Empty::UntilEof))),
        (Head, 204, fixed, invalid),
        (
            Head,
            200,
            conflict,
            Err(Error::ContentLengthWithTransferEncoding),
        ),
    ] {
        assert!(
            message.response(method, status) == expected,
            "status {status}"
        );
    }
    for status in [200, 204, 205] {
        assert!(none.response(Connect, status) == Err(Error::SuccessfulConnectIsTransition));
    }
}

#[test]
fn response_outcome() {
    let none = Message::new(None, Transfer::None);
    let fixed = Message::new(Some(7), Transfer::None);
    let conflict = Message::new(Some(0), Transfer::Chunked);
    let intent = switch::Intent::Connect;
    let switched = Ok(Outcome::Switch(switch::Kind::Connect));
    let rejected = Err(framing::Response::Transition(
        switch::Error::UnexpectedSwitch,
    ));
    for (method, intent, status, message, expected) in [
        (Connect, intent, 200, none, switched),
        (Connect, intent, 200, fixed, switched),
        (Connect, intent, 200, conflict, switched),
        (
            Connect,
            intent,
            407,
            fixed,
            Ok(Outcome::Message(ResponseBody::Fixed(7))),
        ),
        (Other, switch::Intent::None, 101, none, rejected),
    ] {
        let conn = field::Connection::default();
        assert!(Outcome::admit(method, intent, status, message, conn, None) == expected);
    }
}
