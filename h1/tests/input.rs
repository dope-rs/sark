pub mod common;

use std::num::NonZero;

use common::head::Request;
use o3::buffer::{self, bytes::scope::Source, bytes::window::Snapshot};
use sark_h1::View;

#[test]
fn retains_selected_head() {
    let wire = b"GET /route?name=value HTTP/1.1\r\n\r\n";
    let mut expected = [b'b'; 512];
    expected[..wire.len()].copy_from_slice(wire);
    for buffered in [true, false] {
        let mut bytes = [b'a'; 1024];
        bytes[192..704].copy_from_slice(&expected);
        let owner;
        let input = if buffered {
            owner = Snapshot::try_copy(&bytes, NonZero::<usize>::MIN).expect("source");
            let window = buffer::View::new(&owner)
                .try_get(128..896)
                .expect("guard window");
            View::Buffered(window)
        } else {
            owner = Snapshot::default();
            View::Borrowed(&bytes[128..896])
        };
        let source = &input.as_slice()[64..576];
        let selected = input.select(source).expect("head selection");
        let data = selected.as_slice();
        assert_eq!(data, source);
        let head = &data[..wire.len()];
        let parsed = Request::line(head).expect("selected request line");
        let path = parsed.path().expect("origin path");
        let query = parsed.plan().query_span().expect("query span");
        assert_eq!(head, wire);
        assert_eq!(head.as_ptr(), source.as_ptr());
        assert_eq!(path, b"/route");
        assert_eq!(path.as_ptr(), head[4..].as_ptr());
        assert_eq!(&head[query.start()..query.end()], b"name=value");

        let body = selected.try_prefix(source.len()).expect("retained head");
        assert_eq!(body.as_ref().as_ptr() == source.as_ptr(), buffered);
        drop(owner);
        bytes.fill(0);
        assert_eq!(body.as_ref(), &expected);
    }
}
