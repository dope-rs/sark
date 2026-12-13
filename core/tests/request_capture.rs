pub mod common;

use common::requests;
use o3::buffer::storage::Shared;
use sark_core::{
    request::{BindError, binding::Parsed, field, frame::capture::Path},
    route::PathCapture,
};
use sark_http::{
    field::text::IntError,
    request::{Error, Layout, RangeError, span::Span},
};

#[test]
fn capture_offsets() {
    let target = b"/items/42/42x?query";
    let first = PathCapture::new(target, 7..9).expect("first segment");
    let last = PathCapture::new(target, 10..13).expect("last segment");
    let copied = Shared::try_copy(&target[..13]).expect("matched prefix");
    let layout = requests::Schema::try_layout(0, copied.len()).expect("request capture fixture");
    let request = Parsed::<_, requests::Schema>::try_bind(copied, layout, [first, last].into(), ())
        .expect("matched capture prefix");
    assert_eq!(Path::at::<0>(&request).try_parse::<usize>(), Ok(42));
    assert_eq!(
        Path::at::<1>(&request).try_parse::<usize>(),
        Err(field::Error::Integer {
            start: 10,
            end: 13,
            cause: IntError::InvalidByte,
        }),
    );
}

#[test]
fn capture_bounds() {
    let wire = b"/42/84".as_slice();
    let target = &wire[..3];
    assert!(PathCapture::new(target, 1..4).is_none());
    assert!(PathCapture::new(target, target.len()..1).is_none());
    assert!(PathCapture::new(target, 3..3).is_some());
    assert_eq!(
        <usize as field::Value>::try_parse(target, 1..4),
        Err(field::Error::Path(RangeError::Bounds {
            start: 1,
            end: 4,
            capacity: 3,
        })),
    );
    let target = requests::Schema::try_layout(0, target.len()).expect("target");
    let route = Span::checked(3, 3).expect("route");
    let layout = Layout::new(target.target(), None, Some(route));
    let capture = PathCapture::new(wire, 1..3).expect("capture");
    let result = Parsed::<_, requests::Schema>::try_bind(wire, layout, [capture; 2].into(), ());
    let rejected = result.err().expect("route outside target");
    let (owner, error) = rejected.into_parts();
    assert_eq!(error, BindError::Layout(Error::InvalidRange));
    assert!(std::ptr::eq(owner, wire));
}
