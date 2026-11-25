pub mod common;
use common::request::*;
use sark::core::{
    body::{Contiguous, Project as _, admit::Retention},
    route::{Project, Schema},
};

#[test]
fn selects_storage() {
    assert_eq!(Raw::BODY_RETENTION, Retention::Retained);
    assert_eq!(Json::BODY_RETENTION, Retention::Retained);
    assert_eq!(Len::BODY_RETENTION, Retention::Discarded);
}

#[test]
fn decodes_json() {
    let mut body = body(br#"{"value":42}"#);
    let scope = Contiguous::try_project(&mut body).expect("contiguous body");
    let request = Json::try_view(&(), scope).expect("JSON request");
    assert_eq!(request.body.value, 42);
}

#[test]
fn borrowed_json_is_wired() {
    let bytes = br#"{"text":"alpha","number":42}"#;
    let mut body = body(bytes);
    let scope = Contiguous::try_project(&mut body).expect("contiguous body");
    let request = Plain::try_view(&(), scope).expect("borrowed JSON request");
    assert!(std::ptr::eq(request.body.text.as_slice(), &bytes[9..14]));
    assert!(std::ptr::eq(request.body.number.as_slice(), &bytes[25..27]));
}
