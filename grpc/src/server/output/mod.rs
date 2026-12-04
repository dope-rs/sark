use sark_http::field;

pub mod raw;

#[repr(u8)]
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Phase<P = ()> {
    Head = 0,
    Body = 1,
    Partial(P) = 2,
}

const _: () = assert!(
    std::mem::size_of::<Phase>() == std::mem::size_of::<Phase<std::convert::Infallible>>()
        && std::mem::align_of::<Phase>() == std::mem::align_of::<Phase<std::convert::Infallible>>()
);

pub(in crate::server) const HEADERS: [field::Entry<'static>; 2] = [
    field::Entry::pseudo(
        field::Pseudo::Status,
        field::literal!(field::Value::try_bytes(b"200")),
    ),
    field::Entry::new(
        field::literal!(field::Lower::try_bytes(b"content-type")),
        field::literal!(field::Value::try_bytes(b"application/grpc+proto")),
    ),
];
