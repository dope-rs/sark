pub mod common;

use sark_h2::hpack::{capacity::Error, encode::Encoder};
use sark_http::payload::compress::dynamic::plan;

#[test]
fn rejects_encoder_limit() {
    assert!(matches!(
        Encoder::try_new(usize::MAX),
        Err(Error::Plan(plan::Error::Capacity {
            actual: usize::MAX,
            maximum,
        })) if maximum == u32::MAX as usize
    ));
}
