use crate::{client, frame};
use dope_manifold::io;

pub struct Say<'a> {
    pub(super) keys: &'a mut client::Keys,
    pub(super) space: io::Space<'a, io::Apart>,
}

impl Say<'_> {
    pub fn text(&mut self, text: &str) -> Result<(), client::Full> {
        self.send(frame::Kind::Text, text.as_bytes())
    }

    pub fn binary(&mut self, bytes: &[u8]) -> Result<(), client::Full> {
        self.send(frame::Kind::Binary, bytes)
    }

    pub fn ping<const N: usize>(&mut self, bytes: &[u8; N]) -> Result<(), client::Full> {
        const {
            use crate::frame::SHORT;
            assert!(N <= SHORT as usize, "a ping holds 125 bytes at most")
        }
        self.send(frame::Kind::Ping, bytes)
    }

    fn send(&mut self, kind: frame::Kind, body: &[u8]) -> Result<(), client::Full> {
        use crate::role::{Client, Role as _};
        let sent = Client::write(self.keys, kind, &mut self.space, body);
        sent.map_err(|_stall| client::Full)
    }
}
