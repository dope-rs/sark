use core::time::Duration;

use o3::buffer::pool::{
    self,
    packed::{self, fold},
};
use sark_core::http::{
    field::{
        Indexing, base64,
        metadata::{block, map::record::Entry, section::rules::RawSelection},
    },
    payload::response::status,
};
use sark_core::manifold::stream::Section;

use crate::{
    Reason, Retained,
    details::Binary,
    protocol::{
        request::timeout,
        section::{
            PREFIX, current,
            seal::{self, Header, Seal},
        },
    },
};

#[repr(transparent)]
#[derive(Debug)]
pub(crate) struct Valid(fold::Records<PREFIX>);

#[derive(Debug)]
pub(crate) enum Failure {
    Capacity,
    Message(pool::RepairError),
    Timeout(timeout::Error),
    Binary { field: Binary, error: base64::Error },
}

impl Failure {
    pub(crate) const fn code(&self) -> crate::Code {
        match self {
            Self::Binary { field, error } => field.code(error),
            Self::Timeout(_) => crate::Code::InvalidArgument,
            Self::Capacity | Self::Message(_) => crate::Code::Internal,
        }
    }
}

impl From<fold::Error> for Failure {
    fn from(error: fold::Error) -> Self {
        match error {
            fold::Error::Name(_) | fold::Error::Length(_) | fold::Error::Offset => Self::Capacity,
        }
    }
}

fn admit<C: block::Initial>(
    owner: Retained,
    kind: block::Kind,
    pick: impl RawSelection,
) -> Result<(fold::Cursor<PREFIX>, Header), seal::Error> {
    let mut seal = Seal::new(kind, pick);
    let mut cursor = fold::Cursor::new(owner.into());
    while let Some(field) = cursor
        .field()
        .map_err(Failure::from)
        .map_err(seal::Error::Fold)?
    {
        current::field::<C>(field, &mut seal).map_err(seal::Error::Fold)?;
    }
    Ok((cursor, seal.finish::<C>()?))
}

impl Valid {
    pub(in crate::protocol) fn admit<C: block::Initial>(
        owner: Retained,
        kind: block::Kind,
        pick: impl RawSelection,
    ) -> Result<(Self, Header), seal::Error> {
        let (cursor, header) = admit::<C>(owner, kind, pick)?;
        Ok((Self(cursor.finish()), header))
    }

    pub(crate) const fn owner(&self) -> &fold::Records<PREFIX> {
        &self.0
    }

    pub(in crate::protocol) fn timeout(&self) -> Option<Duration> {
        timeout::duration(self.0.suffix())
    }

    pub(crate) fn entries(
        owner: Option<&fold::Records<PREFIX>>,
    ) -> impl Iterator<Item = Entry<'_>> {
        fold::Records::entries(owner).map(Self::entry)
    }

    fn entry(field: packed::Record<'_>) -> Entry<'_> {
        let index = if field.flag {
            Indexing::Never
        } else {
            Indexing::Allowed
        };
        Entry::new(field.name, field.value).with_index(index)
    }
}

impl PartialEq for Valid {
    fn eq(&self, other: &Self) -> bool {
        fold::Records::entries(Some(&self.0)).eq(fold::Records::entries(Some(&other.0)))
    }
}

impl Eq for Valid {}

const _: () = {
    assert!(size_of::<Retained>() == size_of::<pool::Span>());
    assert!(size_of::<Option<Retained>>() == size_of::<Retained>());
    assert!(size_of::<Valid>() == size_of::<Retained>());
    assert!(size_of::<Option<Valid>>() == size_of::<Valid>());
};

#[repr(transparent)]
#[derive(Debug)]
pub(crate) struct Trailers(fold::Text<PREFIX>);

pub(crate) enum Terminal {
    Trailers(crate::Code, Trailers),
    Http(status::Code),
}

impl Terminal {
    pub(crate) fn new(
        owner: Retained,
        section: Section,
        initial: Option<status::Code>,
    ) -> Result<Self, crate::Status> {
        let kind = match section {
            Section::Initial => block::Kind::Initial,
            Section::Trailing => block::Kind::Trailers,
        };
        let (cursor, header) = admit::<block::Response>(owner, kind, ())?;
        let Some(code) = header.code else {
            return match section {
                Section::Initial => Ok(Self::Http(header.http)),
                Section::Trailing => initial.map(Self::Http).ok_or_else(|| {
                    crate::Status::new(crate::Code::Internal, Reason::StatusMissing)
                }),
            };
        };
        let trailers = Trailers(cursor.freeze());
        if let Some(bytes) = trailers.details() {
            crate::details::RichStatus::check(code, bytes)?;
        }
        Ok(Self::Trailers(code, trailers))
    }
}

impl Trailers {
    pub(crate) fn message(&self) -> Option<&str> {
        self.0.as_str()
    }

    pub(crate) fn details(&self) -> Option<&[u8]> {
        self.owner().present::<false>()
    }

    pub(crate) fn owner(&self) -> &fold::Records<PREFIX> {
        self.0.records()
    }
}

const _: () = assert!(size_of::<Trailers>() == size_of::<Valid>());
