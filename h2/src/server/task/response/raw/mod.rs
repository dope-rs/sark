mod end;
mod output;
mod terminal;

pub use end::End;
pub use output::Output;
pub use terminal::Terminal;

use crate::frame::numbers;
use o3::mem::slot;
use sark_core::manifold::task::Body;
use std::convert::Infallible;

pub struct Installed(());

impl<Tag, S> From<slot::Occupied<'_, Body<Tag, S>>> for Installed {
    fn from(body: slot::Occupied<'_, Body<Tag, S>>) -> Self {
        drop(body.into_uninit());
        Self(())
    }
}

pub trait Stored<'d, C: Copy> {
    type Stream: End<'d, C>;
    fn into_stream(self) -> Result<Option<Self::Stream>, numbers::ErrorCode>;
}
impl<'d, C: Copy> Stored<'d, C> for Option<(Infallible, Infallible)> {
    type Stream = Infallible;
    fn into_stream(self) -> Result<Option<Infallible>, numbers::ErrorCode> {
        Ok(None)
    }
}
impl<'d, C: Copy, T: End<'d, C>> Stored<'d, C> for Result<Option<T>, numbers::ErrorCode> {
    type Stream = T;
    fn into_stream(self) -> Result<Option<T>, numbers::ErrorCode> {
        self
    }
}
