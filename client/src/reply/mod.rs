use o3::buffer::{
    resident,
    segments::Count,
    storage,
};
use sark_http::{h1::head::response::Coding, payload::response::status};

use crate::protocol::response;

pub mod assembly;
pub mod body;
pub mod decode;
pub mod detach;
mod plan;

use detach::{Error, Part};
use plan::{Mode, Plan};

/// A filtered borrowed view over retained incoming response fields.
pub struct Headers<'a, S: AsRef<[u8]>> {
    fields: &'a response::Fields<S>,
    omitted: bool,
}

impl<'a, S: AsRef<[u8]>> Headers<'a, S> {
    pub fn get(&self, name: impl AsRef<str>) -> Option<&'a [u8]> {
        let name = name.as_ref();
        let bytes = name.as_bytes();
        if self.omitted
            && (bytes.eq_ignore_ascii_case(b"content-encoding")
                || bytes.eq_ignore_ascii_case(b"content-length"))
        {
            None
        } else {
            self.fields.get(name)
        }
    }
}

/// Incoming response retaining its metadata-pool borrow and driver-bound bytes.
///
pub struct Scoped<'a, 'd> {
    status: status::Code,
    coding: Option<Coding>,
    pub(crate) headers: response::Fields<resident::Shared<'d>>,
    trailers: Option<response::Fields<resident::Shared<'d>>>,
    body: body::Scoped<'a, 'd>,
}

impl<'a, 'd> Scoped<'a, 'd> {
    pub const fn status(&self) -> status::Code {
        self.status
    }

    pub fn headers(&self) -> Headers<'_, resident::Shared<'d>> {
        Headers {
            fields: &self.headers,
            omitted: self.coding.is_none(),
        }
    }

    pub const fn trailers(&self) -> Option<&response::Fields<resident::Shared<'d>>> {
        self.trailers.as_ref()
    }

    pub const fn body(&self) -> &body::Scoped<'a, 'd> {
        &self.body
    }

    /// Transfers the body owner and releases the unused response fields.
    pub fn into_body(self) -> body::Scoped<'a, 'd> {
        self.body
    }

    /// Detaches every owner while preserving body segment boundaries.
    /// This allocates at most one metadata block and one shared byte block.
    /// Each original nonempty segment keeps its extent in the reserved pool.
    pub fn try_retain(mut self) -> Result<Retained, Error> {
        let plan = Plan::try_new(&mut self, Mode::Detach)?;
        let segments = plan.segments();
        let target =
            body::Vacant::try_new(segments).map_err(|cause| Error::Metadata { segments, cause })?;
        let mut copies = plan.allocate()?;
        let target = target;
        let headers = self.headers.try_retain(&mut copies, Part::Headers)?;
        let mut source = self.body;
        let body = match target {
            body::Vacant::Empty => body::Retained::Empty,
            body::Vacant::One => {
                let Some(owner) = source.pop() else {
                    return Err(Error::BodyCount {
                        expected: Count::ONE,
                        actual: Count::EMPTY,
                    });
                };
                let owner = copies.try_retain(owner, Part::Body)?;
                let Ok(owner) = storage::NonEmpty::try_new(owner) else {
                    return Err(Error::BodyCount {
                        expected: Count::ONE,
                        actual: Count::EMPTY,
                    });
                };
                body::Retained::One(owner)
            }
            body::Vacant::Many(mut chain) => {
                while let Some(owner) = source.pop() {
                    let owner = copies.try_retain(owner, Part::Body)?;
                    let segment = chain.count();
                    if let Err(rejected) = chain.try_push(owner) {
                        return Err(Error::MetadataCommit {
                            segment,
                            cause: rejected.discard(),
                        });
                    }
                }
                chain.into_shape()
            }
        };
        drop(source);
        let trailers = match self.trailers {
            Some(fields) => Some(fields.try_retain(&mut copies, Part::Trailers)?),
            None => None,
        };
        Ok(Response {
            status: self.status,
            headers,
            trailers,
            body,
            omitted: self.coding.is_none(),
        })
    }

    /// Detaches the response and joins a fragmented body in one shared block.
    ///
    /// All required byte copies share at most one allocation.
    pub fn try_flatten(mut self) -> Result<Contiguous, Error> {
        let mode = if self.body.contiguous().is_some() {
            Mode::Detach
        } else {
            Mode::Copy
        };
        let mut copies = Plan::try_new(&mut self, mode)?.allocate()?;
        let headers = self.headers.try_retain(&mut copies, Part::Headers)?;
        let mut source = self.body;
        let body = if mode == Mode::Copy {
            copies.flatten(source)?
        } else {
            let body = match source.pop() {
                Some(owner) => copies.try_retain(owner, Part::Body)?,
                None => storage::Shared::new(),
            };
            drop(source);
            body
        };
        let trailers = match self.trailers {
            Some(fields) => Some(fields.try_retain(&mut copies, Part::Trailers)?),
            None => None,
        };
        Ok(Response {
            status: self.status,
            headers,
            trailers,
            body,
            omitted: self.coding.is_none(),
        })
    }
}

pub type Retained = Response<body::Retained>;
pub type Contiguous = Response<storage::Shared>;

/// Detached response fields paired with their concrete body owner.
pub struct Response<B> {
    status: status::Code,
    headers: response::Fields<storage::Shared>,
    trailers: Option<response::Fields<storage::Shared>>,
    body: B,
    omitted: bool,
}

impl<B> Response<B> {
    pub const fn status(&self) -> status::Code {
        self.status
    }

    pub fn headers(&self) -> Headers<'_, storage::Shared> {
        Headers {
            fields: &self.headers,
            omitted: self.omitted,
        }
    }

    pub const fn trailers(&self) -> Option<&response::Fields<storage::Shared>> {
        self.trailers.as_ref()
    }

    pub const fn body(&self) -> &B {
        &self.body
    }
}
