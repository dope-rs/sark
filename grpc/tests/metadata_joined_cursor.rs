pub mod common;

use common::headers::{self, Fields};
use sark_grpc::Status;
use sark_http::field::{Indexing, metadata::map::record::Entry};

#[test]
fn retains_following_field() {
    let mut value = vec![b','];
    value.extend_from_slice(&b"YWFh".repeat(21));
    value.extend_from_slice(b"YQ,,");
    let fields = Fields(
        &[],
        [
            Entry::new(b"trace-bin", &value).with_index(Indexing::Never),
            Entry::new(b"x-after", b"after"),
            headers::TRAILERS[0],
        ],
    );
    let status = Status::from_fields(&fields).expect("joined metadata");
    assert_eq!(
        status
            .metadata()
            .entries()
            .map(|entry| (entry.name, entry.value, entry.indexing))
            .collect::<Vec<_>>(),
        headers::JOINED,
    );
}
