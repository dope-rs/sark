use sark_core::http::{field, h1::field::Connection, payload::response::status};

use crate::upgrade::{Error, Header, Need, Negotiation, state};

#[derive(Default)]
pub struct Admission {
    upgrade: state::State,
    accept: Option<[u8; 28]>,
}

impl Admission {
    pub fn push(&mut self, name: &[u8], value: &[u8]) -> Result<(), Error> {
        if let Some(header) = Negotiation::from_name(name) {
            return Err(Error::Unsupported(header));
        }
        if name.eq_ignore_ascii_case(b"upgrade") {
            self.upgrade.push(value)?;
        } else if name.eq_ignore_ascii_case(b"sec-websocket-accept") {
            if self.accept.is_some() {
                return Err(Error::Duplicate(Header::Accept));
            }
            let value = field::Error::trim_ows(value);
            let Ok(accept) = <&[u8; 28]>::try_from(value) else {
                return Err(Error::AcceptLength {
                    actual: value.len(),
                });
            };
            self.accept = Some(*accept);
        }
        Ok(())
    }

    pub fn finish(
        self,
        wire: super::Version,
        status: status::Code,
        conn: Connection,
    ) -> Result<[u8; 28], Error> {
        super::require_http11(wire)?;
        if status != status::Code::SWITCHING_PROTOCOLS {
            return Err(Error::Status(status));
        }
        self.upgrade.require()?;
        if conn.is_close() {
            return Err(Error::Close);
        }
        if !conn.is_upgrade() {
            return Err(Error::Connection);
        }
        self.accept.ok_or(Error::Missing(Need::Accept))
    }
}

const _: () = assert!(core::mem::size_of::<Admission>() <= 32);
