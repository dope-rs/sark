use o3::buffer::write::{self, Pair, consume};

use crate::{frame::Frame, inbound, server::Single};

/// The application may write only within its admitted response budget.
pub struct Response<'a> {
    pub(super) write: write::raw::Slice<'a, &'a mut usize>,
}

impl<'a> From<Single<'a, usize>> for Response<'a> {
    fn from(grant: Single<'a, usize>) -> Self {
        Self { write: grant.write }
    }
}

impl<'a> Response<'a> {
    pub const REJECTION: &'static [u8] = b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\nSec-WebSocket-Version: 13\r\nContent-Length: 0\r\n\r\n";
    pub const FORBIDDEN: &'static [u8] =
        b"HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Length: 0\r\n\r\n";

    pub fn try_text(&mut self, text: &str) -> Result<(), consume::Error> {
        self.put(0x1, text.as_bytes())
    }

    pub fn try_binary(&mut self, data: &[u8]) -> Result<(), consume::Error> {
        self.put(0x2, data)
    }

    /// Writes the complete opening response into already reserved output.
    pub fn upgrade_into(
        mut write: write::raw::Slice<'a, &'a mut usize>,
        accept: &[u8; 28],
    ) -> Result<(), consume::Error> {
        let prefix = b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: ";
        Pair::try_new(&mut write, prefix, accept, b"\r\n\r\n", &[])?.commit();
        Ok(())
    }

    fn put(&mut self, opcode: u8, data: &[u8]) -> Result<(), consume::Error> {
        Frame::server(opcode, data).try_write(&mut self.write)
    }

    pub(super) fn try_reply<'p>(
        &mut self,
        pending: inbound::Required<'_, 'p, inbound::ClientPeer>,
    ) -> Result<inbound::Event<'p>, consume::Error> {
        let reply = pending.reply();
        self.put(reply.opcode(), reply.payload())?;
        Ok(pending.commit())
    }

    pub(super) fn close_code(&mut self, code: u16) -> Result<(), consume::Error> {
        self.put(0x8, &code.to_be_bytes())
    }
}
