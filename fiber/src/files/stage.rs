use dope_fiber::file::pipe;
use std::borrow;

/// an upload: a file that nobody sees before it is whole
pub struct Stage(pub(super) pipe::Out);

impl Stage {
    pub fn send<'b>(&mut self, bytes: impl Into<borrow::Cow<'b, [u8]>>) -> pipe::Say<'_> {
        self.0.send(bytes)
    }

    /// puts it under its name; 409 for whoever was not the first
    #[dope_fiber::fiber]
    pub async fn finish(self) -> sark::Result<()> {
        use dope_fiber::file::{Fault, pipe::Cut};
        use dope_sys::file::Open;
        match self.0.finish().await {
            Err(Cut::File(Fault::File(Open::Exists(_)))) => {
                use sark::Status;
                Err(Status::CONFLICT.into())
            }
            done => Ok(done?),
        }
    }
}
