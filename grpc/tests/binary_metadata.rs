pub mod common;

use common::headers::{self, Capture, Fields};
use sark_grpc::{
    metadata::Metadata,
    protocol::{request, response},
};
use sark_http::field::{Indexing, metadata::map::record::Entry};

#[test]
fn binary_round_trip() {
    for entry in [
        Entry::new(b"trace-bin", &[0, 1, 2, 255]).with_index(Indexing::Never),
        Entry::new(b"trace-bin", headers::PAYLOAD),
    ] {
        let mut metadata = Metadata::new();
        metadata.push_entry(entry).expect("binary metadata");
        let fields = Capture::try_collect(
            request::Fields::new(b"/service/method", None, &metadata).expect("request fields"),
        )
        .expect("emitted fields");
        if entry.indexing == Indexing::Never {
            let wire = Entry::new(entry.name, b"AAEC/w").with_index(Indexing::Never);
            assert!(fields.iter().any(|field| field == wire));
        }
        let head = request::Head::from_fields(&fields).expect("binary request");
        assert!(head.metadata().entries().eq([entry]));
    }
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
    assert!(
        head.metadata()
            .values(b"joined-bin")
            .eq([b"a".as_slice(), b"bc", b"d"])
    );
}

#[test]
fn emits_large_metadata() {
    let mut metadata = Metadata::new();
    metadata
        .push(b"x-large", &[b'a'; 1_024])
        .expect("valid large metadata");
    let fields = Capture::try_collect(response::Initial(&metadata)).expect("emitted fields");
    assert_eq!(fields.iter().count(), 3);
    assert!(
        fields
            .iter()
            .any(|field| field == Entry::new(b"x-large", &[b'a'; 1_024]))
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
