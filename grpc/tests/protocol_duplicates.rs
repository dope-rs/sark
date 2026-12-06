pub mod common;

use common::{grpc::wire::Peer, headers};
use sark_grpc::{
    Code, Reason,
    details::{Diagnostic, Fault},
    protocol::{request, response},
};
use sark_http::field::metadata::block;
use sark_http::field::metadata::map::Owned;

#[test]
fn routes_mixed_media() {
    use sark_core::manifold::stream::Boundary;
    use sark_grpc::protocol::section::{Destination, Plan};
    use sark_h2::conn::{event::Event, machine::Connection};
    use sark_http::field::{self, Entry, Pseudo, Value};

    let [_, scheme, path, host, grpc, te] = Peer::try_headers(b"/svc/M").expect("request fields");
    let method = Entry::pseudo(Pseudo::Method, field::literal!(Value::try_bytes(b"GET")));
    let http = headers::field(b"content-type", b"application/grpcweb");
    let mut client = Connection::<block::Response>::try_new().expect("client");
    let mut server = Connection::<block::Plan, Plan<Destination>>::try_new().expect("server");
    for (first, last, selected) in [(http, grpc, true), (grpc, http, true), (http, http, false)] {
        client
            .streams()
            .headers()
            .request([method, scheme, path, host, first, te, last], Boundary::End)
            .expect("send request");
        while client.queued() != 0 {
            let (left, right) = client.output();
            let count = left.len() + right.len();
            for bytes in [left, right].into_iter().flat_map(|part| part.chunks(7)) {
                let _ = server.ingress().ingest(bytes).expect("receive fragment");
            }
            client.transfer().drain(count);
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
                assert_eq!(
                    matches!(head.selection().as_ref(), Destination::Grpc),
                    selected
                );
                event.discard();
                break;
            }
            event.discard();
        }
    }
}

#[test]
fn rejects_duplicate_path() {
    let fields = vec![
        Owned::try_new(b":method", b"POST").expect("owned field"),
        Owned::try_new(b":scheme", b"https").expect("owned field"),
        Owned::try_new(b":path", b"/service/method").expect("owned field"),
        Owned::try_new(b":path", b"/service/other").expect("owned field"),
        Owned::try_new(b"content-type", b"application/grpc").expect("owned field"),
        Owned::try_new(b"te", b"trailers").expect("owned field"),
    ];

    let error = (request::Head::from_fields(&fields))
        .err()
        .expect("duplicate :path must be rejected");
    assert!((error.code()) == (Code::InvalidArgument));
}

#[test]
fn keeps_request_slots() {
    let fields = vec![
        Owned::try_new(b":method", b"POST").expect("owned field"),
        Owned::try_new(b":scheme", b"https").expect("owned field"),
        Owned::try_new(b":path", b"/service/method").expect("owned field"),
        Owned::try_new(b":authority", b"localhost").expect("owned field"),
        Owned::try_new(b"content-type", b"application/grpc+proto").expect("owned field"),
        Owned::try_new(b"te", b"trailers").expect("owned field"),
    ];

    let head = request::Head::from_fields(&fields).expect("valid request head");
    assert_eq!(head.path(), b"/service/method");
    assert_eq!(head.authority(), Some(b"localhost".as_slice()));
}

#[test]
fn rejects_response_field() {
    let fields = vec![
        Owned::try_new(b":method", b"POST").expect("owned field"),
        Owned::try_new(b":scheme", b"https").expect("owned field"),
        Owned::try_new(b":path", b"/service/method").expect("owned field"),
        Owned::try_new(b"content-type", b"application/grpc+proto").expect("owned field"),
        Owned::try_new(b"te", b"trailers").expect("owned field"),
        Owned::try_new(b"grpc-message", b"not-a-request-field").expect("owned field"),
    ];

    let error = (request::Head::from_fields(&fields))
        .err()
        .expect("response field in request must be rejected");
    assert!((error.code()) == (Code::InvalidArgument));
}

#[test]
fn rejects_early_status() {
    let fields = vec![
        Owned::try_new(b":status", b"200").expect("owned field"),
        Owned::try_new(b"content-type", b"application/grpc+proto").expect("owned field"),
        Owned::try_new(b"grpc-status", b"0").expect("owned field"),
    ];

    let error = (response::Head::from_fields(&fields))
        .err()
        .expect("status in an open response must be rejected");
    assert!((error.code()) == (Code::Internal));
}

#[test]
fn rejects_ignored_controls() {
    for value in headers::RAW_CONTROL_VALUES {
        let fields =
            headers::try_request(
                [Owned::try_new(b"grpc-ignored", value).expect("raw field bytes")],
            )
            .expect("request fields");
        let error = request::Head::from_fields(&fields)
            .err()
            .expect("ignored gRPC fields still require HTTP value admission");
        assert!(matches!(
            Diagnostic::from(&error),
            Diagnostic::Local {
                code: Code::InvalidArgument,
                reason: Reason::FieldSection,
            }
        ));
    }
}

#[test]
fn retains_te_errors() {
    for value in [b"TrAiLeRs".as_slice(), b"trailers, trailers"] {
        let mut fields = headers::try_request([]).expect("request fields");
        *fields.last_mut().expect("TE field") = Owned::try_new(b"te", value).expect("owned field");
        let error = request::Head::from_fields(&fields)
            .err()
            .expect("strict gRPC TE");
        assert!(matches!(
            Diagnostic::from(&error),
            Diagnostic::SectionStored(Fault::Te)
        ));
    }
    let fields = headers::try_request([Owned::try_new(b"te", b"trailers").expect("owned field")])
        .expect("request fields");
    let error = request::Head::from_fields(&fields)
        .err()
        .expect("duplicate gRPC TE");
    assert!(matches!(
        Diagnostic::from(&error),
        Diagnostic::SectionStored(Fault::Duplicate)
    ));
}
