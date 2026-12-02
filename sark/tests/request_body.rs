pub mod common;
use common::request::*;
use sark::{core::route::Project, http::field::metadata::section::storage::Bytes};

#[test]
fn decodes_json() {
    let mut body = br#"{"value":42}"#.as_slice();
    let request =
        <Json as Project<'_, &mut &[u8]>>::try_view::<Bytes>(&(), &mut body).expect("JSON request");
    assert_eq!(request.body.value, 42);
}

#[test]
fn borrowed_json_is_wired() {
    let bytes = br#"{"text":"alpha","number":42}"#;
    let mut body = bytes.as_slice();
    let request = <Plain as Project<'_, &mut &[u8]>>::try_view::<Bytes>(&(), &mut body)
        .expect("borrowed JSON request");
    assert!(std::ptr::eq(request.body.text.as_slice(), &bytes[9..14]));
    assert!(std::ptr::eq(request.body.number.as_slice(), &bytes[25..27]));
}
