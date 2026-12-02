pub mod common;

use common::hpack::SHORTEST_LITERALS;
use sark_h2::hpack::encode::Encoder;

#[test]
fn shortest_literals() {
    let mut encoder = Encoder::try_new(0).expect("encoder");
    for (field, expected) in SHORTEST_LITERALS {
        let mut output = Vec::new();
        encoder.try_encode([field], &mut output).expect("literal");
        assert_eq!(output, expected);
    }
}
