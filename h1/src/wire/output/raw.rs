use crate::wire::Failure;
use o3::mem::{self, lease};
use sark_http::payload::fixed;

pub enum Written<'d, I, B = ()> {
    Inline,
    Fixed(fixed::Body<'d>),
    External(B),
    Stream(I),
    Rejected(Failure),
}

impl<'d, I, B: mem::Return<Item = ()>> Written<'d, I, mem::Lease<B, lease::Open>> {
    /// # Safety
    /// An external result must be consumed with the original admitted output.
    pub unsafe fn retain(self) -> Written<'d, I> {
        match self {
            Self::Inline => Written::Inline,
            Self::Fixed(body) => Written::Fixed(body),
            Self::External(body) => {
                body.into_parts();
                Written::External(())
            }
            Self::Stream(stream) => Written::Stream(stream),
            Self::Rejected(error) => Written::Rejected(error),
        }
    }
}
