use common::headers::{self, Fields};
use sark_http::field::Indexing;
pub mod common;

use sark_grpc::{
    metadata::Metadata,
    protocol::{request, response},
};
use sark_http::field::metadata::map::record::Entry;

#[test]
fn emits_binary_unpadded() {
    let mut metadata = Metadata::new();
    metadata
        .push_entry(Entry::new(b"trace-bin", &[0, 1, 2, 255]).with_index(Indexing::Never))
        .expect("sensitive metadata");

    let fields = headers::Capture::try_collect(
        request::Fields::new(b"/service/method", None, &metadata).expect("valid request metadata"),
    )
    .expect("emitted fields");
    let trace = fields
        .iter()
        .find(|field| field.name == b"trace-bin")
        .expect("binary metadata field");

    assert_eq!(trace.value, b"AAEC/w");
    assert_eq!(trace.indexing, Indexing::Never);
    let head = request::Head::from_fields(&fields).expect("sensitive request metadata");
    assert_eq!(
        head.metadata()
            .entries()
            .next()
            .expect("binary entry")
            .indexing,
        Indexing::Never
    );
}

#[test]
fn accepts_binary_forms() {
    let fields = Fields(
        &headers::REQUEST,
        [
            Entry::new(b"padded-bin", b"AAEC/w=="),
            Entry::new(b"plain-bin", b"eHl6"),
            Entry::new(b"joined-bin", b"YQ==,YmM,ZA=="),
        ],
    );
    let head = request::Head::from_fields(&fields).expect("valid binary metadata");

    assert_eq!(
        head.metadata().values(b"padded-bin").next(),
        Some([0, 1, 2, 255].as_slice())
    );
    assert_eq!(
        head.metadata().values(b"plain-bin").next(),
        Some(b"xyz".as_slice())
    );
    assert_eq!(
        head.metadata().values(b"joined-bin").collect::<Vec<_>>(),
        [b"a".as_slice(), b"bc".as_slice(), b"d".as_slice()]
    );
}

#[test]
fn roundtrips_large_binary() {
    let raw = headers::PAYLOAD;
    let mut metadata = Metadata::new();
    metadata
        .push(b"trace-bin", raw)
        .expect("bounded binary metadata");
    let fields = headers::Capture::try_collect(
        request::Fields::new(b"/service/method", None, &metadata).expect("request fields"),
    )
    .expect("emitted fields");
    let head = request::Head::from_fields(&fields).expect("decoded request fields");

    assert_eq!(head.metadata().values(b"trace-bin").next(), Some(raw));
}

#[test]
fn emits_large_metadata() {
    let mut metadata = Metadata::new();
    metadata
        .push(b"x-large", &[b'a'; 1_024])
        .expect("valid large metadata");
    let fields =
        headers::Capture::try_collect(response::Initial(&metadata)).expect("emitted fields");
    assert_eq!(fields.iter().count(), 3);
    assert_eq!(
        fields
            .iter()
            .find(|field| field.name == b"x-large")
            .expect("large metadata")
            .value,
        &[b'a'; 1_024]
    );
}

#[test]
fn drops_invalid_ascii() {
    let fields = Fields(
        &headers::REQUEST,
        [
            Entry::new(b"x-good", b"visible"),
            Entry::new(b"x-bad", b"bad\x80value"),
            Entry::new(b"grpc-future", b"ignored"),
        ],
    );
    let head = request::Head::from_fields(&fields).expect("valid request");
    let metadata = head.metadata();

    assert_eq!(
        metadata.values(b"x-good").next(),
        Some(b"visible".as_slice())
    );
    assert_eq!(metadata.values(b"x-bad").next(), None);
    assert_eq!(metadata.values(b"grpc-future").next(), None);
}

#[test]
fn rejects_malformed_binary() {
    for value in [b"A".as_slice(), b"@@==".as_slice(), b"YR==".as_slice()] {
        let fields = Fields(&headers::REQUEST, [Entry::new(b"trace-bin", value)]);
        assert!(request::Head::from_fields(&fields).is_err());
    }
}
