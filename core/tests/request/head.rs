use o3::alloc;
use sark_core::decode::HeadError;
use sark_core::http::{
    field::{self, text::IntError},
    method,
    payload::response::status::Code,
};
use std::convert::Infallible;

#[test]
fn maps_head_statuses() {
    let syntax = method::Error::Syntax(field::Error::Empty);
    let oom = method::Error::Allocation(alloc::Exhausted);
    for (error, status) in [
        (HeadError::<Infallible>::BadRequest, Code::BAD_REQUEST),
        (HeadError::ContentLength(IntError::Empty), Code::BAD_REQUEST),
        (HeadError::NotFound, Code::NOT_FOUND),
        (HeadError::Method(syntax), Code::BAD_REQUEST),
        (HeadError::Method(oom), Code::INTERNAL_SERVER_ERROR),
    ] {
        assert_eq!(error.status(), status);
    }

    let error = HeadError::Schema(7_u8);
    assert_eq!(error.status(), Code::BAD_REQUEST);
    assert!(matches!(error, HeadError::Schema(7)));
}
