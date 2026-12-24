use sark_ws::{client, role};
use std::io;

pub trait Side: role::Role {
    fn pen() -> Self::Pen;
}

impl Side for role::Server {
    fn pen() -> Self::Pen {
        Self::Pen::default()
    }
}

impl Side for role::Client {
    fn pen() -> client::Keys {
        use dope::random::{Domain, Salt, Seed};
        let seed = Seed::from_bytes([7; 16]);
        client::Keys::new(Salt::from_seed(&seed, Domain::new(*b"testkeys", 0)))
    }
}

/// the head in which a client asks for the upgrade
pub struct Asked(pub String);

impl Asked {
    pub fn read(peer: &mut impl io::Read) -> Self {
        use dope_test::http::Head;
        Self(Head::read(peer).expect("a head").0)
    }

    pub fn key(&self) -> &str {
        let (_, rest) = self.0.split_once("Sec-WebSocket-Key: ").expect("key");
        rest.split_once("\r\n").expect("line").0
    }

    /// the head that agrees to it
    pub fn yes(&self) -> String {
        use sark::reply::Sheet;
        use sark_ws::upgrade::Key;
        let accept = Key::read(self.key().as_bytes()).and_then(|key| key.accept());
        let mut head = Sheet::default();
        head.run(accept.expect("nonce").head(None, b""));
        String::from_utf8(head.into()).expect("head")
    }
}
