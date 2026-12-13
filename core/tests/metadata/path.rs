use crate::common::http::field::sections::{H2_REQUEST, PATH_VALUES};
use sark_core::http::field::{head, metadata::map::record::Span};

#[test]
fn compressed_paths() {
    for &(value, expected) in PATH_VALUES {
        for split in 0..=value.len() {
            let mut gate = H2_REQUEST;
            assert_eq!(
                gate.accept_value(
                    head::Name::Path,
                    Span::new(&value[..split], &value[split..])
                ),
                expected,
                "{value:?} split at {split}",
            );
        }
    }
}
