pub mod common;

use common::{
    field::sections::LENGTH_INVALID,
    response::{
        headers::{self, Admit as _},
        phase::{INVALID, VALID},
    },
};
use sark_http::field::{
    head,
    metadata::{
        block::{self, Initial as _, Validation},
        map::record::Span,
        section::storage::{self, Tag},
    },
};

#[test]
fn user_slot_bounds() {
    for slot in [storage::Slot::exact::<0>(), storage::Slot::exact::<65529>()] {
        assert_eq!(Tag::user(slot).user_slot(), Some(slot));
    }
    assert_eq!(
        storage::Slot::try_usize(65530)
            .expect_err("reserved tags reduce the slot domain")
            .actual(),
        65530,
    );
    assert_eq!(Tag::PROTOCOL.user_slot(), None);
}

#[test]
fn asterisk_needs_options() {
    for version in [block::Version::Two, block::Version::Three] {
        for (kind, method, expected) in headers::ASTERISK_METHODS {
            let mut fields = headers::ASTERISK.to_vec();
            if method == b"CONNECT" {
                fields.push((head::Name::Protocol, b"websocket"));
            }
            fields.push((head::Name::Method, method));
            for _ in 0..2 {
                let gate = block::Gate::<block::Plan>::new(kind, block::Connect::Enabled, version);
                let (plan, verdict) = gate.fields(&fields);
                assert_eq!(verdict, expected);
                assert_eq!(
                    plan.map(block::Plan::form),
                    (expected == block::Validation::Valid).then_some(block::Form::Asterisk),
                );
                fields.reverse();
            }
        }
    }
}

#[test]
fn retains_response_method() {
    for version in [block::Version::Two, block::Version::Three] {
        for (method, expected) in headers::METHODS {
            let mut fields = headers::TARGET.to_vec();
            fields.push((head::Name::Method, method));
            let (plan, verdict) = block::Gate::<block::Plan>::new(
                block::Kind::Initial,
                block::Connect::Disabled,
                version,
            )
            .fields(&fields);
            assert_eq!(verdict, Validation::Valid);
            assert_eq!(plan.map(block::Plan::method), Some(expected));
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
        let verdict = block::Gate::<block::Plan>::new(
            block::Kind::Initial,
            block::Connect::Disabled,
            block::Version::Two,
        )
        .accept_name(proof.head());
        assert_eq!(verdict, block::Validation::Malformed);
    }
}

#[test]
fn rejects_request_pseudo_fields() {
    for fields in [
        [
            (head::Name::Method, b"GET".as_slice()),
            (head::Name::Scheme, b"https"),
            (head::Name::Path, b"/asset"),
            (head::Name::Status, b"200"),
        ],
        [
            (head::Name::Method, b"GET".as_slice()),
            (head::Name::Scheme, b"https"),
            (block::Name::classify(b"content-type").head(), b"text/plain"),
            (head::Name::Path, b"/asset"),
        ],
    ] {
        let (_, verdict) = block::Gate::<block::Plan>::new(
            block::Kind::Initial,
            block::Connect::Disabled,
            block::Version::Two,
        )
        .fields(&fields);
        assert_eq!(verdict, Validation::Malformed);
    }
}

#[test]
fn rejects_response_pseudo_fields() {
    let mut gate = block::Gate::<block::Response>::new(
        block::Kind::Initial,
        block::Connect::Disabled,
        block::Version::Two,
    );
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

    let mut gate = block::Gate::<block::Response>::new(
        block::Kind::Initial,
        block::Connect::Disabled,
        block::Version::Two,
    );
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
    for value in [b"a\r\nb".as_slice(), b"a\0b", b" a", b"a\t"] {
        let mut scan = block::Value::new();
        scan.extend(&value[..1]);
        scan.extend(&value[1..]);
        assert_eq!(scan.finish(), block::Validation::Malformed);
    }
    let mut scan = block::Value::new();
    scan.extend(b"a\t");
    scan.extend(b" b");
    assert_eq!(scan.finish(), block::Validation::Valid);
}

#[test]
fn validates_response_phase() {
    for version in [block::Version::Two, block::Version::Three] {
        for &(first, second, phase) in VALID {
            let response = block::Gate::response(version, Span::new(first, second));
            assert_eq!(response.validation(), block::Validation::Valid);
            assert_eq!(response.into_parts().0, Some(phase));
        }
        for status in INVALID {
            let response = block::Gate::response(version, Span::from_slice(status));
            assert_eq!(response.validation(), block::Validation::Malformed);
            assert_eq!(response.into_parts().0, None);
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
    for index in 0..3 {
        for duplicate in [false, true] {
            let mut fields = request.to_vec();
            if duplicate {
                fields.insert(index, request[index]);
            } else {
                fields.remove(index);
            }
            let (_, verdict) = block::Gate::<block::Plan>::new(
                block::Kind::Initial,
                block::Connect::Disabled,
                block::Version::Two,
            )
            .fields(&fields);
            assert_eq!(verdict, Validation::Malformed);
        }
    }
    for (index, value) in [(0, b"bad method".as_slice()), (2, b""), (2, b"asset")] {
        let mut fields = request;
        fields[index].1 = value;
        let (_, verdict) = block::Gate::<block::Plan>::new(
            block::Kind::Initial,
            block::Connect::Disabled,
            block::Version::Two,
        )
        .fields(&fields);
        assert_eq!(verdict, Validation::Malformed);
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
        let (_, verdict) = block::Gate::<block::Plan>::new(
            block::Kind::Initial,
            block::Connect::Disabled,
            block::Version::Two,
        )
        .fields(&fields);
        assert_eq!(verdict, Validation::Malformed, "{values:?}");
    }
}
