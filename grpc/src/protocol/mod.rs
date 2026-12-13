//! gRPC request, response, and metadata field protocol.

use sark_core::{
    http::{field, payload::compress::dynamic},
    literal,
};

pub(crate) const fn list_size(field: field::Entry<'_>) -> usize {
    field.name().len() + field.value().get().len() + dynamic::ENTRY_OVERHEAD
}

pub mod request;
pub mod response;
#[doc(hidden)]
pub mod section;

struct ContentType;

impl field::Constant for ContentType {
    const ENTRY: field::Entry<'static> = field::Entry::new(
        literal!(field::Lower::try_bytes(b"content-type")),
        literal!(field::Value::try_bytes(b"application/grpc+proto")),
    );
}
