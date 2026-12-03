use sark_http::h1::head::line;
pub mod common;

use std::num::NonZero;

use o3::buffer::{self, bytes::window::Snapshot};
use sark_h1::View;
use sark_http::{
    owner::handoff::{Selection, Slot},
    payload::response::Body as _,
};

#[test]
fn retains_selected_head() {
    for buffered in [true, false] {
        let mut bytes = [b'a'; 1024];
        bytes[192..704].fill(b'b');
        let owner = Snapshot::try_copy(&bytes, NonZero::<usize>::MIN).expect("source");
        let window = buffer::View::new(&owner)
            .try_get(128..896)
            .expect("guard window");
        let input = if buffered {
            View::Buffered(window)
        } else {
            View::Borrowed(&bytes[128..896])
        };
        let body = {
            let source = &input.as_slice()[64..576];
            let slot = Slot::ready(None).with_head(input);
            let Selection::Head(selected) = source.try_resolve(&slot).expect("head selection")
            else {
                panic!("guard source");
            };
            let body = selected
                .try_prefix(selected.as_slice().len())
                .expect("retained head selection");
            assert_eq!(body.as_slice().as_ptr() == source.as_ptr(), buffered);
            body
        };
        drop(owner);
        bytes.fill(0);
        assert_eq!(body.as_slice(), &[b'b'; 512]);
    }
}

#[test]
fn parses_original_window() {
    let wire = b"GET /route?name=value HTTP/1.1\r\n\r\n";
    let mut bytes = b"ignored!".to_vec();
    bytes.extend_from_slice(wire);
    bytes.extend_from_slice(b"trailing");
    let owner = Snapshot::try_copy(&bytes, NonZero::<usize>::MIN).expect("source allocation");
    let window = buffer::View::new(&owner)
        .try_get(8..8 + wire.len())
        .expect("request window");
    for input in [View::Borrowed(wire), View::Buffered(window)] {
        let source = input.as_slice();
        let parsed = line::Request::parse_with(source, u8::MAX)
            .expect("valid request line")
            .expect("complete request line");
        let path = parsed.path().expect("origin path");
        let query = parsed.plan().query_span().expect("query span");
        assert_eq!(source, wire);
        assert_eq!(source.as_ptr(), input.as_slice().as_ptr());
        assert_eq!(path, b"/route");
        assert_eq!(path.as_ptr(), source[4..].as_ptr());
        assert_eq!(&source[query.start()..query.end()], b"name=value");
    }
}
