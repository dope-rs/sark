use sark_http::{
    field,
    h1::{field::Connection, framing},
    request::span::Span,
};

use crate::upgrade::{Error, Header, Key, Need, state};

#[derive(Clone, Copy, Default)]
pub struct Admission<T = Span> {
    upgrade: state::State,
    version: bool,
    key: Option<Key>,
    origin: Option<T>,
    cookie: Option<T>,
}

impl<T: Copy> Admission<T> {
    pub fn push(&mut self, name: &[u8], value: &[u8]) -> Result<(), Error> {
        if name.eq_ignore_ascii_case(b"upgrade") {
            self.upgrade.push(value)?;
        } else if name.eq_ignore_ascii_case(b"sec-websocket-version") {
            if self.version {
                return Err(Error::Duplicate(Header::Version));
            }
            let actual = field::Error::trim_ows(value);
            if let Some((offset, actual, want)) = mismatch(actual, b"13") {
                return Err(Error::WsVersion {
                    offset,
                    actual,
                    want,
                });
            }
            self.version = true;
        } else if name.eq_ignore_ascii_case(b"sec-websocket-key") {
            if self.key.is_some() {
                return Err(Error::Duplicate(Header::Key));
            }
            self.key = Some(Key::parse(field::Error::trim_ows(value)).map_err(Error::Key)?);
        }
        Ok(())
    }

    pub fn field(&mut self, name: &[u8], value: &[u8], source: T) -> Result<(), Error> {
        let (slot, header) = if name.eq_ignore_ascii_case(b"origin") {
            (&mut self.origin, Header::Origin)
        } else if name.eq_ignore_ascii_case(b"cookie") {
            (&mut self.cookie, Header::Cookie)
        } else {
            return self.push(name, value);
        };
        if slot.replace(source).is_some() {
            Err(Error::Duplicate(header))
        } else {
            Ok(())
        }
    }

    pub const fn origin(&self) -> Option<T> {
        self.origin
    }

    pub const fn cookie(&self) -> Option<T> {
        self.cookie
    }

    pub fn finish(
        self,
        method: &[u8],
        target: &[u8],
        wire: super::Version,
        body: framing::RequestBody,
        conn: Connection,
        path: &[u8],
    ) -> Result<[u8; 28], Error> {
        if let Some((offset, actual, want)) = mismatch(method, b"GET") {
            return Err(Error::Method {
                offset,
                actual,
                want,
            });
        }
        super::require_http11(wire)?;
        if !path.is_empty()
            && let Some((offset, actual, want)) = mismatch(target, path)
        {
            return Err(Error::Target {
                offset,
                actual,
                want,
            });
        }
        if body != framing::RequestBody::Empty {
            return Err(Error::Body(body));
        }
        if conn.is_close() {
            return Err(Error::Close);
        }
        if !conn.is_upgrade() {
            return Err(Error::Connection);
        }
        self.upgrade.require()?;
        if !self.version {
            return Err(Error::Missing(Need::Version));
        }
        self.key
            .as_ref()
            .map(Key::accept)
            .ok_or(Error::Missing(Need::Key))
    }
}

fn mismatch(actual: &[u8], want: &[u8]) -> Option<(usize, Option<u8>, Option<u8>)> {
    for (offset, (&actual, &want)) in actual.iter().zip(want).enumerate() {
        if actual != want {
            return Some((offset, Some(actual), Some(want)));
        }
    }
    let shared = actual.len().min(want.len());
    (actual.len() != want.len()).then_some((
        shared,
        actual.get(shared).copied(),
        want.get(shared).copied(),
    ))
}

const _: () = assert!(core::mem::size_of::<Admission>() <= 48);

impl sark_http::h1::head::Admission for Admission {
    type Input<'a> = &'a sark_http::h1::head::line::Request<
        'a, &'a sark_http::h1::head::line::Parts,
    >;
    type Admitted = ([u8; 28], Option<Span>, Option<Span>);
    type Error = Error;

    const MAX_BYTES: usize = 16 * 1024;

    fn field(&mut self, name: &[u8], value: &[u8], span: Span) -> Result<(), Error> {
        Self::field(self, name, value, span)
    }

    fn finish<'a>(
        self,
        request: Self::Input<'a>,
        fields: &sark_http::h1::head::request::Fields,
        body: framing::RequestBody,
    ) -> Result<Self::Admitted, Error> {
        Ok((
            self.finish(
                request.method(),
                request.target(),
                request.version(),
                body,
                fields.routing.connection(),
                b"",
            )?,
            self.origin(),
            self.cookie(),
        ))
    }
}
