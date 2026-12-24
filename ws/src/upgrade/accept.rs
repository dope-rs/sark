use o3::data::bytes::write;

const HEAD: &str = "HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\nconnection: Upgrade\r\nsec-websocket-accept: ";

pub struct Accept([u8; 28]);

impl PartialEq<[u8]> for Accept {
    fn eq(&self, text: &[u8]) -> bool {
        self.0 == *text
    }
}

impl Accept {
    pub(super) fn new(digest: [u8; 20]) -> Self {
        use o3::data::bytes::text::Base64;
        Self(Base64::spell(&digest))
    }

    pub fn head<'a>(&self, name: Option<&'a str>, more: &'a [u8]) -> impl write::Phrase + use<'a> {
        let name = name.map(|name| ("\r\nsec-websocket-protocol: ", name));
        ((HEAD, self.0), (name, ("\r\n", (more, "\r\n"))))
    }
}
