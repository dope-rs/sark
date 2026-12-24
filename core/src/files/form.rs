use crate::{files, reply};
use dope::file;
use std::{ops, rc};

/// a file in one coding, in memory or on the disk
pub struct Form {
    pub tag: files::Tag,
    pub body: files::Body,
}

impl From<reply::Made> for Form {
    fn from(text: reply::Made) -> Self {
        Self {
            tag: files::Tag::text(text.as_ref()),
            body: files::Body::Here(rc::Rc::new(text)),
        }
    }
}

impl Form {
    pub fn size(&self) -> u64 {
        match &self.body {
            files::Body::Here(text) => text.as_ref().as_ref().len() as u64,
            files::Body::Far(far) => far.size,
        }
    }

    /// what its bytes are read from, none if that is not open yet
    pub(super) fn open(&self) -> Option<Open<'_>> {
        Some(match &self.body {
            files::Body::Here(text) => Open::Here(text),
            files::Body::Far(far) => Open::Disk(far.held()?),
        })
    }

    /// is its text on its way to somebody
    pub(super) fn is_out(&self) -> bool {
        matches!(&self.body, files::Body::Here(text) if reply::Made::is_out(text))
    }

    /// is it sent from the disk only because the shelf had no room for it
    pub(super) const fn is_short(&self) -> bool {
        use crate::files::Facts;
        matches!(&self.body, files::Body::Far(far) if far.size <= Facts::NEAR)
    }
}

pub(super) enum Open<'a> {
    Here(&'a rc::Rc<reply::Made>),
    Disk(rc::Rc<file::File>),
}

impl Open<'_> {
    /// a part of the file, which `Want` has judged
    pub(super) fn part<C: reply::Carrier, H: reply::Headers>(
        self,
        (out, lead): (reply::Out<'_, C, H>, reply::Lead),
        range: ops::Range<u64>,
    ) -> reply::Sent {
        match self {
            Self::Here(text) => {
                use crate::reply::{Load, Part};
                let part = Part::new(text.clone(), range);
                let load = part.map_or(Load::Fixed(b""), Load::Part);
                out.page().file(lead, load)
            }
            Self::Disk(file) => {
                use crate::files::Rest;
                out.page().goes(lead, Rest { file, range })
            }
        }
    }
}
