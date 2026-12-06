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
