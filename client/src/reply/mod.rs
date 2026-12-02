use std::convert::Infallible;

use o3::buffer::{
    raw::Chunks,
    resident,
    segments,
    storage,
};
use sark_http::{h1::head::response::Coding, payload::response::status};

use crate::protocol::response;

pub mod decode;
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
    pub(crate) headers: response::Fields<storage::Shared<resident::State<'d>>>,
    trailers: Option<response::Fields<storage::Shared<resident::State<'d>>>>,
    root: &'a segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    key: segments::raw::Key,
}

mod raw {
    use super::*;
    use crate::protocol::{self, sequence};

    impl<'a, 'd> Scoped<'a, 'd> {
        pub const fn status(&self) -> status::Code {
            self.status
        }

        pub fn headers(&self) -> Headers<'_, storage::Shared<resident::State<'d>>> {
            Headers {
                fields: &self.headers,
                omitted: self.coding.is_none(),
            }
        }

        pub const fn trailers(&self) -> Option<&response::Fields<storage::Shared<resident::State<'d>>>> {
            self.trailers.as_ref()
        }

        pub fn count(&self) -> segments::Count {
            // SAFETY: this response owns this root's key for its complete lifetime.
            unsafe { self.root.count(&self.key) }
        }

        pub fn contiguous(&self) -> Option<&[u8]> {
            // SAFETY: the key's nodes stay borrowed for the returned byte loan.
            unsafe { self.root.contiguous(&self.key) }
        }
    }

    impl Drop for Scoped<'_, '_> {
        fn drop(&mut self) {
            // SAFETY: this response solely owns every node named by its root's key.
            unsafe { self.key.clear(self.root) };
        }
    }

    // SAFETY: both operations borrow the same sole key and its exact initialized bytes.
    unsafe impl<'d> Chunks for Scoped<'_, 'd> {
        type Cursor<'data>
            = segments::raw::Cursor<'data, 'd, Infallible>
        where
            Self: 'data;

        fn len(&self) -> usize {
            unsafe { self.root.len(&self.key) }
        }

        fn chunks(&self) -> Self::Cursor<'_> {
            unsafe { segments::raw::Cursor::from_key(self.root, &self.key) }
        }
    }

    impl<'a, 'd> Scoped<'a, 'd> {
        pub(crate) fn try_head(
            pool: &'a segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
            event: response::Event<'d>,
        ) -> Result<Option<Self>, crate::Error> {
            use response::Event;

            match event {
                Event::Informational(_) => Ok(None),
                Event::Head(head) => {
                    let (status, coding, headers) = head.into_parts();
                    Ok(Some(Self {
                        status,
                        coding: Some(coding),
                        headers,
                        trailers: None,
                        root: pool,
                        key: segments::raw::Key::EMPTY,
                    }))
                }
                Event::Data(_) => Err(sequence(sequence::Phase::Head, sequence::Event::Data)),
                Event::Trailers(_) => {
                    Err(sequence(sequence::Phase::Head, sequence::Event::Trailers))
                }
            }
        }

        pub(crate) fn missing_head() -> crate::Error {
            sequence(sequence::Phase::Head, sequence::Event::End)
        }

        pub(crate) fn accept(&mut self, event: response::Event<'d>) -> Result<(), crate::Error> {
            use response::Event;

            match event {
                Event::Informational(_) => Err(self.sequence(sequence::Event::Informational)),
                Event::Head(_) => Err(self.sequence(sequence::Event::Head)),
                Event::Data(data) if self.trailers.is_none() => {
                    let owner = match storage::NonEmpty::try_new(data.into_owner()) {
                        Ok(owner) => owner,
                        Err(_) => return Ok(()),
                    };
                    // SAFETY: this response exclusively owns the key issued from this root.
                    unsafe { self.key.try_insert(self.root, owner) }.map_err(|rejected| {
                        crate::Error::Capacity(crate::capacity::Error::ResponseSegments(
                            rejected.discard(),
                        ))
                    })
                }
                Event::Data(_) => Err(self.sequence(sequence::Event::Data)),
                Event::Trailers(trailers) if self.trailers.is_none() => {
                    self.trailers = Some(trailers);
                    Ok(())
                }
                Event::Trailers(_) => Err(self.sequence(sequence::Event::Trailers)),
            }
        }

        fn sequence(&self, event: sequence::Event) -> crate::Error {
            let phase = if self.trailers.is_none() {
                sequence::Phase::Body
            } else {
                sequence::Phase::Trailers
            };
            sequence(phase, event)
        }
    }

    fn sequence(phase: sequence::Phase, event: sequence::Event) -> crate::Error {
        crate::Error::Protocol(protocol::Error::Sequence(sequence::Error::new(
            phase, event,
        )))
    }
}
