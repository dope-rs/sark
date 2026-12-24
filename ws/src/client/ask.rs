use crate::{ask, upgrade};
use dope_manifold::io;
use sark::reply;

const FIXED: &str =
    "Accept: */*\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: ";

pub struct Ask<'a> {
    sheet: reply::Sheet<'a>,
    key: upgrade::Key,
}

impl<'a> Ask<'a> {
    pub fn new<B>(space: &'a mut io::Space<'_, B>, key: upgrade::Key) -> Self {
        Self {
            sheet: space.into(),
            key,
        }
    }

    pub fn get(self, host: &str, path: &str) -> Result<ask::Lines<'a>, ask::Wrong> {
        use crate::ask::Base;
        use sark::Verb;
        let key = (self.key.as_ref(), "\r\nConnection: Upgrade\r\n");
        let base = Base::new("", host, (FIXED, key))?;
        ask::Lines::open(self.sheet, &base, Verb::Get, path)
    }
}
