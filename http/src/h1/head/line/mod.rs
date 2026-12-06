mod cursor;
pub mod error;
mod request;
mod sealed;
mod version;

pub(in crate::h1::head) use cursor::Cursor;
pub use request::Request;
pub use version::Version;

use crate::{
    field::{self, scan::Match},
    h1::target,
    method,
    payload::response::status::Code,
    request::span,
};

#[derive(Clone, Copy)]
pub(in crate::h1::head) enum Progress<T> {
    Complete(T),
    Partial(Cursor),
}

#[derive(Clone, Copy)]
pub struct Parts {
    target: span::Span,
    plan: target::Target,
    version: Version,
    matched: Option<method::Known>,
}

impl Parts {
    pub const fn target_span(&self) -> span::Span {
        self.target
    }

    pub const fn plan(&self) -> target::Target {
        self.plan
    }

    pub const fn version(&self) -> Version {
        self.version
    }

    pub const fn matched(&self) -> Option<method::Known> {
        self.matched
    }

    pub const fn end(&self) -> usize {
        self.target.end() + 11
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::h1::head) struct Status {
    pub(in crate::h1::head) version: Version,
    pub(in crate::h1::head) code: Code,
}

#[derive(Clone, Copy)]
pub struct Response<'a> {
    reason: &'a [u8],
    pub(in crate::h1::head) status: Status,
}

impl Response<'_> {
    pub fn parse(bytes: &[u8]) -> Result<Option<Response<'_>>, error::Response> {
        Self::progress::<false>(bytes).map(|progress| match progress {
            Progress::Complete(response) => Some(response),
            Progress::Partial(_) => None,
        })
    }

    pub(in crate::h1::head) fn progress<const CLOSED: bool>(
        bytes: &[u8],
    ) -> Result<Progress<Response<'_>>, error::Response> {
        let line = if CLOSED {
            bytes
                .split_last_chunk::<2>()
                .ok_or(error::Response::Syntax)?
                .0
        } else {
            let Some(end) = Match::find(b'\r', bytes) else {
                return Ok(Progress::Partial(Cursor::at(bytes.len())));
            };
            match end.suffix().first() {
                None => return Ok(Progress::Partial(Cursor::at(end.start()))),
                Some(b'\n') => end.prefix(),
                Some(_) => return Err(error::Response::Syntax),
            }
        };
        parse_response(line).map(Progress::Complete)
    }
}

impl<'a> Response<'a> {
    pub const fn version(&self) -> Version {
        self.status.version
    }

    pub const fn status(&self) -> Code {
        self.status.code
    }

    pub fn reason(&self) -> &'a [u8] {
        self.reason
    }

    pub const fn end(&self) -> usize {
        self.reason.len() + 15
    }
}

fn parse_response(line: &[u8]) -> Result<Response<'_>, error::Response> {
    let Some((version, [b' ', a, b, c, b' ', reason @ ..])) = line.split_first_chunk::<8>() else {
        return Err(error::Response::Syntax);
    };
    let version = Version::parse(version).ok_or(error::Response::Syntax)?;
    let [a, b, c] = [a, b, c].map(|digit| digit.wrapping_sub(b'0'));
    if a > 9 || b > 9 || c > 9 || !reason.iter().copied().all(field::Error::is_text) {
        return Err(error::Response::Syntax);
    }
    let status = u16::from(a) * 100 + u16::from(b) * 10 + u16::from(c);
    let status = Code::from_u16(status).map_err(error::Response::Status)?;
    Ok(Response {
        reason,
        status: Status {
            version,
            code: status,
        },
    })
}

const _: () = assert!(core::mem::size_of::<Request<&[u8]>>() <= 10 * core::mem::size_of::<usize>());
const _: () = assert!(core::mem::size_of::<Response<'_>>() <= 3 * core::mem::size_of::<usize>());
