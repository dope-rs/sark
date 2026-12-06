pub mod common;

use common::{
    grpc::wire::Peer,
    headers::{self, Fields},
};
use sark_grpc::{
    Code, Reason, Status,
    details::{Diagnostic, Fault},
    protocol::{request, response},
};
use sark_http::field::metadata::block;
use sark_http::field::metadata::map::record::Entry;

#[test]
fn routes_mixed_media() {
    use sark_core::manifold::stream::Boundary;
    use sark_grpc::protocol::section::{Destination, PREFIX};
    use sark_h2::conn::{event::Event, machine::Connection};
    use sark_http::field::metadata::section::rules::RetainRaw;
    use sark_http::field::{self, Entry, Pseudo, Value};
    use sark_http::literal;

    let [_, scheme, path, host, grpc, te] = Peer::try_headers(b"/svc/M").expect("request fields");
    let method = Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"GET")));
    let http = Entry::new(
        literal!(field::Lower::try_bytes(b"content-type")),
        literal!(Value::try_bytes(b"application/grpcweb")),
    );
    let mut client = Connection::<block::Response>::try_new().expect("client");
    let mut server =
        Connection::<block::Plan, RetainRaw<PREFIX, Destination>>::try_new().expect("server");
    for (first, last, selected) in [(http, grpc, true), (grpc, http, true), (http, http, false)] {
        client
            .egress()
            .request([method, scheme, path, host, first, te, last], Boundary::End)
            .expect("send request");
        while client.protocol().queued() != 0 {
            let (left, right) = client.protocol().output();
            let count = left.len() + right.len();
            for bytes in [left, right].into_iter().flat_map(|part| part.chunks(7)) {
                let _ = server.ingress().ingest(bytes).expect("receive fragment");
            }
            client.consume(count);
        }
        loop {
            while !server.has_event() {
                assert!(
                    server
                        .ingress()
                        .resume()
                        .expect("receive headers")
                        .is_ready()
                );
            }
            let event = server.next_event().expect("published event");
            if let Event::Head { head, .. } = event.get() {
                assert_eq!(matches!(head.selection(), Destination::Grpc), selected);
                event.discard();
                break;
            }
            event.discard();
        }
    }
}

#[test]
fn rejects_duplicate_path() {
    let [method, scheme, path, _, te] = headers::REQUEST;
    let fields = Fields(
        &[],
        [
            method,
            scheme,
            path,
            Entry::new(b":path", b"/service/other"),
            Entry::new(b"content-type", b"application/grpc"),
            te,
        ],
    );

    let error = (request::Head::from_fields(&fields))
        .err()
        .expect("duplicate :path must be rejected");
    assert!((error.code()) == (Code::InvalidArgument));
}

#[test]
fn keeps_request_slots() {
    let [method, scheme, path, media, te] = headers::REQUEST;
    let fields = Fields(
        &[],
        [
            method,
            scheme,
            path,
            Entry::new(b":authority", b"localhost"),
            media,
            te,
        ],
    );

    let head = request::Head::from_fields(&fields).expect("valid request head");
    assert_eq!(head.path(), b"/service/method");
    assert_eq!(head.authority(), Some(b"localhost".as_slice()));
}

#[test]
fn rejects_response_field() {
    let fields = Fields(
        &headers::REQUEST,
        [Entry::new(b"grpc-message", b"not-a-request-field")],
    );

    let error = (request::Head::from_fields(&fields))
        .err()
        .expect("response field in request must be rejected");
    assert!((error.code()) == (Code::InvalidArgument));
}

#[test]
fn rejects_early_status() {
    let fields = Fields(&headers::RESPONSE, headers::TRAILERS);

    let error = (response::Head::from_fields(&fields))
        .err()
        .expect("status in an open response must be rejected");
    assert!((error.code()) == (Code::Internal));
}

#[test]
fn rejects_control_values() {
    let request = Fields(
        &headers::REQUEST,
        [Entry::new(b"grpc-ignored", b"raw\rvalue")],
    );
    let initial = Fields(
        &headers::RESPONSE,
        [Entry::new(b"grpc-message", b"raw\nvalue")],
    );
    let trailers = Fields(
        &headers::TRAILERS,
        [Entry::new(b"grpc-ignored", b"raw\0value")],
    );
    for error in [
        request::Head::from_fields(&request).err(),
        response::Head::from_fields(&initial).err(),
        Status::from_fields(&trailers).err(),
    ] {
        assert!(matches!(
            error.as_ref().map(Diagnostic::from),
            Some(Diagnostic::Local {
                code: Code::InvalidArgument,
                reason: Reason::FieldSection
            })
        ));
    }
}

#[test]
fn retains_te_errors() {
    for value in [b"TrAiLeRs".as_slice(), b"trailers, trailers"] {
        let mut fields = headers::REQUEST;
        fields[4] = Entry::new(b"te", value);
        let error = request::Head::from_fields(&Fields(&fields, []))
            .err()
            .expect("strict gRPC TE");
        assert!(matches!(
            Diagnostic::from(&error),
            Diagnostic::SectionStored(Fault::Te)
        ));
    }
    let fields = Fields(&headers::REQUEST, [Entry::new(b"te", b"trailers")]);
    let error = request::Head::from_fields(&fields)
        .err()
        .expect("duplicate gRPC TE");
    assert!(matches!(
        Diagnostic::from(&error),
        Diagnostic::SectionStored(Fault::Duplicate)
    ));
}
