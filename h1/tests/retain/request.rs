use o3::buffer::bytes::window::{Cursor, Snapshot};
use std::num::NonZero;

use dope_test::alloc::Tracker;
use o3::buffer::write::{Sink as _, consume::Consume as _};
use sark_core::http::{h1::head::line, payload::response::Method};
use sark_core::request::Values;
use sark_h1::session::serve::Scanned;

use crate::common::head::{Admission, Request, Setup};
const HEAD: &[u8] = b"POST /retain?key=value HTTP/1.1\r\nHost: local\r\nContent-Length: 1\r\n\r\n";

#[test]
fn request_layout() {
    let mut owner = Snapshot::default();
    let mut cursor = Cursor::Borrowed((&mut owner, HEAD));
    let line = line::Request::parse(&mut cursor)
        .expect("valid request line")
        .expect("complete request line");
    let (_, wire) = Request::wire(&line).expect("wire head");
    assert_eq!(
        wire.layout.authority().expect("host").get(HEAD),
        Some(b"local".as_slice())
    );
    let (_, values) = Scanned::<Request, Admission, Values<()>, _>::scan::<false>(
        &line,
        &mut Default::default(),
        &mut Admission::default(),
        Method::Other,
    )
    .expect("values head")
    .expect("complete");
    assert_eq!(size_of_val(&values.layout), 0);
    assert_eq!(values.framing.body(), wire.framing.body());
}

#[test]
fn retention_follows_window() -> Result<(), Setup> {
    let end = 128 + HEAD.len();
    let mut bytes = vec![0; 128 * 1024];
    for (capacity, expected) in [(None, 1), (Some(end), 0), (Some(bytes.len()), 1)] {
        let mut owner;
        let cursor = if let Some(capacity) = capacity {
            bytes[128..end].copy_from_slice(HEAD);
            let size = NonZero::new(capacity).expect("head capacity");
            owner = Snapshot::try_copy(&bytes[..capacity], size).expect("head owner");
            owner.try_consume(128).expect("head window");
            Cursor::Buffered(&mut owner)
        } else {
            owner = Snapshot::default();
            bytes[..HEAD.len()].copy_from_slice(HEAD);
            Cursor::Borrowed((&mut owner, &bytes[..HEAD.len()]))
        };
        let retained = Request::retain(cursor, expected)?;
        drop(owner);
        bytes[..end].fill(0);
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
    source.write_slice(&HEAD[split..]).expect("head suffix");
    let mut input = source.into_source();
    let retained = Request::retain(Cursor::Buffered(&mut input), 0)?;
    assert_eq!(retained.owner().as_ref(), HEAD);
    Ok(())
}
