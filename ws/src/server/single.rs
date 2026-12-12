use o3::buffer::write::{self, consume};

use crate::{
    frame::{Plan, sealed},
    server::Message,
};

/// One frame in its initially reserved output.
pub struct Single<'a, B = Plan> {
    pub(super) write: write::raw::Slice<'a, &'a mut usize>,
    pub(super) budget: B,
}

impl<'a> Single<'a> {
    pub fn try_send(self, message: Message<'_>) -> Result<(), consume::Error> {
        let (opcode, data) = match message {
            Message::Text(text) => (0x1, text.as_bytes()),
            Message::Binary(bytes) => (0x2, bytes),
        };
        sealed::write_server(self, opcode, data)
    }

    pub(crate) fn into_parts(self) -> (Plan, write::raw::Slice<'a, &'a mut usize>) {
        (self.budget, self.write)
    }
}
