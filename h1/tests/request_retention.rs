pub mod common;

use o3::buffer::bytes::window::{Cursor, Snapshot};
use o3::mem::Rejected;
use std::num::NonZero;

use dope_test::alloc::Tracker;
use o3::buffer::write::consume::Consume as _;
use sark_core::request::{Values, Wire};
use sark_h1::{
    session::serve::Scanned,
    wire::{read::Storage, recv::BODY_CAPACITY},
};
use sark_http::{h1::head::line, payload::response::Method};

use common::head::{Admission, Request, Setup};
const HEAD: &[u8] = b"POST /retain?key=value HTTP/1.1\r\nHost: local\r\nContent-Length: 1\r\n\r\n";

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn request_layout() {
    let mut owner = Snapshot::default();
    let mut cursor = Cursor::Borrowed((&mut owner, HEAD));
    let line = line::Request::parse(&mut cursor)
        .expect("valid request line")
        .expect("complete request line");
    let wire = Scanned::<Request, Admission, Wire, _>::scan::<false>(
        line,
        (),
        Default::default(),
        Method::Other,
    )
    .map_err(Rejected::discard)
    .expect("wire head")
    .continue_value()
    .expect("complete");
    assert_eq!(
        wire.parsed.layout().authority_in(HEAD),
        Some(b"local".as_slice())
    );
    let values = Scanned::<Request, Admission, Values<()>, _>::scan::<false>(
        wire.parsed.into_origin(),
        (),
        Default::default(),
        Method::Other,
    )
    .map_err(Rejected::discard)
    .expect("values head")
    .continue_value()
    .expect("complete");
    assert_eq!(size_of_val(&values.parsed.layout()), 0);
    assert_eq!(values.head.framing.body(), wire.head.framing.body());
}

#[test]
fn retention_follows_window() -> Result<(), Setup> {
    for (offset, capacity, buffered, expected) in [
        (0, HEAD.len(), false, 1),
        (128, 128 + HEAD.len(), true, 0),
        (128, 128 * 1024, true, 1),
    ] {
        let mut input = vec![0; capacity];
        let end = offset + HEAD.len();
        input[offset..end].copy_from_slice(HEAD);
        let mut owner = if buffered {
            let mut owner = Snapshot::<BODY_CAPACITY>::try_copy(
                &input,
                NonZero::new(capacity).expect("head capacity"),
            )
            .expect("head owner");
            owner.try_consume(offset).expect("head window");
            owner
        } else {
            Snapshot::<BODY_CAPACITY>::default()
        };
        let (pointer, cursor) = if buffered {
            (owner.as_ref().as_ptr(), Cursor::Buffered(&mut owner))
        } else {
            let bytes = &input[offset..end];
            (bytes.as_ptr(), Cursor::Borrowed((&mut owner, bytes)))
        };
        let (retained, count) = Request::retain(cursor, HEAD.len())?;
        assert_eq!(count, expected);
        assert_eq!(retained.owner().as_ref().as_ptr() == pointer, expected == 0);
        drop(owner);
        input.fill(0);
        assert_eq!(retained.owner().as_ref(), HEAD);
    }
    Ok(())
}

#[test]
fn retains_fragmented_head() -> Result<(), Setup> {
    let split = HEAD.len() - 2;
    let mut input = HEAD[..split].to_vec();
    let request = Request::line(input.as_slice())?;
    let (mut source, usage) = Tracker::activity(|| {
        request
            .try_snapshot(NonZero::new(input.len()).expect("nonempty prefix"))
            .expect("partial head source")
    });
    assert!(usage.allocated_bytes <= split + 64);
    input.fill(0);
    let appended = <Wire as Storage<Request, line::Parts>>::append(&mut source, &HEAD[split..])
        .expect("head suffix");
    assert_eq!(appended, &HEAD[split..]);
    let pointer = source.as_ref().as_ptr();
    let mut input = source.into_source();
    let (retained, count) = Request::retain(Cursor::Buffered(&mut input), HEAD.len())?;
    assert_eq!(count, 0);
    assert_eq!(retained.owner().as_ref().as_ptr(), pointer);
    assert_eq!(retained.owner().as_ref(), HEAD);
    Ok(())
}
