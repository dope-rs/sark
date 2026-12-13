use crate::common::http::{
    field::sections::{H2_REQUEST, H2_RESPONSE, LENGTH_INVALID},
    response::{
        headers::{self, Admit as _},
        phase::{INVALID, VALID},
    },
};
use sark_core::http::field::{
    head,
    metadata::{
        block::{self, Initial as _, Validation, Version},
        map::record::Span,
        section::storage::{self, Tag},
    },
};

#[test]
fn user_slot_bounds() {
    for slot in [storage::Slot::exact::<0>(), storage::Slot::exact::<65529>()] {
        assert_eq!(Tag::user(slot).user_slot(), Some(slot));
    }
    assert_eq!(Tag::PROTOCOL.user_slot(), None);
}

#[test]
fn asterisk_needs_options() {
    for version in [Version::Two, Version::Three] {
        for (kind, method, expected) in headers::ASTERISK_METHODS {
            let mut fields = headers::ASTERISK.to_vec();
            if method == b"CONNECT" {
                fields.push((head::Name::Protocol, b"websocket"));
            }
            fields.push((head::Name::Method, method));
            for _ in 0..2 {
                let gate = block::Gate::<block::Plan>::new(kind, block::Connect::Enabled, version);
                let outcome = gate.fields(&fields);
                assert_eq!(outcome.validation(), expected);
                assert_eq!(
                    matches!(outcome, block::Outcome::Initial(plan) if plan.form() == block::Form::Asterisk),
                    expected == Validation::Valid,
                );
                fields.reverse();
            }
        }
    }
}

#[test]
fn retains_response_method() {
    for version in [Version::Two, Version::Three] {
        for (method, expected) in headers::METHODS {
            let mut fields = headers::TARGET.to_vec();
            fields.push((head::Name::Method, method));
            let gate = block::Gate::new(block::Kind::Initial, block::Connect::Disabled, version);
            let outcome = gate.fields(&fields);
            assert!(matches!(outcome, block::Outcome::Initial(plan) if plan.method() == expected));
        }
    }
}

#[test]
fn rejects_invalid_names() {
    for name in [
        b"x bad".as_slice(),
        b"x:y",
        b"x\0y",
        b"x\xff",
        b"x)y",
        b":foo",
        b"Host",
        b"connection",
        b"keep-alive",
        b"transfer-encoding",
    ] {
        let proof = block::Name::classify(name);
        let mut gate = H2_REQUEST;
        assert_eq!(gate.accept_name(proof.head()), Validation::Malformed);
    }
}

#[test]
fn rejects_response_pseudos() {
    let mut gate = H2_RESPONSE;
    let name = block::Name::classify(b"content-type").head();
    gate.accept_name(name);
    gate.accept_value(name, Span::from_slice(b"text/plain"));
    assert_eq!(
        block::Response::finish(&gate).validation(),
        Validation::Malformed
    );
    gate.accept_value(head::Name::Status, Span::from_slice(b"200"));
    assert_eq!(
        block::Response::finish(&gate).validation(),
        Validation::Malformed
    );

    let mut gate = H2_RESPONSE;
    gate.accept_name(head::Name::Status);
    assert_eq!(
        block::Response::finish(&gate).validation(),
        Validation::Malformed
    );
    gate.accept_value(head::Name::Status, Span::from_slice(b"200"));
    assert_eq!(gate.accept_name(head::Name::Method), Validation::Malformed);
}

#[test]
fn validates_discarded() {
    for (value, split, expected) in [
        (b"a\r\nb".as_slice(), 1, Validation::Malformed),
        (b"a\0b", 1, Validation::Malformed),
        (b" a", 1, Validation::Malformed),
        (b"a\t", 1, Validation::Malformed),
        (b"a\t b", 2, Validation::Valid),
    ] {
        let mut scan = block::Value::new();
        scan.extend(&value[..split]);
        scan.extend(&value[split..]);
        assert_eq!(scan.finish(), expected);
    }
}

#[test]
fn validates_response_phase() {
    for version in [Version::Two, Version::Three] {
        for &(first, second, phase) in VALID {
            let response = block::Gate::response(version, Span::new(first, second));
            assert_eq!(response, block::Outcome::Initial(phase));
        }
        for status in INVALID {
            let response = block::Gate::response(version, Span::from_slice(status));
            assert_eq!(response, block::Outcome::Rejected(Validation::Malformed));
        }
    }
}

#[test]
fn required_request_fields() {
    let request: [(head::Name, &[u8]); 4] = [
        (head::Name::Method, b"GET"),
        (head::Name::Scheme, b"https"),
        (head::Name::Path, b"/asset"),
        (head::Name::Authority, b"example.test"),
    ];
    let [method, scheme, path, _] = request;
    let status = (head::Name::Status, b"200".as_slice());
    let content = (
        block::Name::classify(b"content-type").head(),
        b"text/plain".as_slice(),
    );
    for fields in [
        [method, scheme, path, status],
        [method, scheme, content, path],
    ] {
        assert_eq!(
            H2_REQUEST.fields(&fields).validation(),
            Validation::Malformed
        );
    }
    let mut fields = Vec::with_capacity(request.len() + 1);
    for (index, &field) in request[..3].iter().enumerate() {
        for repeat in [false, true] {
            fields.clear();
            fields.extend_from_slice(&request);
            if repeat {
                fields.insert(index, field);
            } else {
                fields.remove(index);
            }
            assert_eq!(
                H2_REQUEST.fields(&fields).validation(),
                Validation::Malformed
            );
        }
    }
    for (index, value) in [(0, b"bad method".as_slice()), (2, b""), (2, b"asset")] {
        let mut fields = request;
        fields[index].1 = value;
        assert_eq!(
            H2_REQUEST.fields(&fields).validation(),
            Validation::Malformed
        );
    }
}

#[test]
fn content_length_invalid() {
    for &values in LENGTH_INVALID {
        let mut fields = headers::TARGET.to_vec();
        fields.push((head::Name::Method, b"GET"));
        fields.extend(
            values
                .iter()
                .map(|value| (head::Name::ContentLength, *value)),
        );
        let verdict = H2_REQUEST.fields(&fields).validation();
        assert_eq!(verdict, Validation::Malformed, "{values:?}");
    }
}
