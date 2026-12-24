use crate::{files, reply};
use dope::file;
use std::{ops, rc};

/// a file in one coding, in memory or on the disk
pub struct Form {
    pub tag: files::Tag,
    pub body: files::Body,
}

impl From<Vec<u8>> for Form {
    fn from(text: Vec<u8>) -> Self {
        Self {
            tag: files::Tag::text(&text),
            body: files::Body::Here(rc::Rc::new(text)),
        }
    }
}

impl Form {
    pub fn size(&self) -> u64 {
        match &self.body {
            files::Body::Here(text) => text.len() as u64,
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

    pub(super) fn weight(&self) -> usize {
        match &self.body {
            files::Body::Here(text) => text.len(),
            files::Body::Far(_) => 0,
        }
    }
}

pub(super) enum Open<'a> {
    Here(&'a rc::Rc<Vec<u8>>),
    Disk(rc::Rc<file::File>),
}

impl Open<'_> {
    /// a part of the file, which `Want` has judged
    pub(super) fn part<C: reply::Carrier, H: reply::Headers>(
        self,
        out: reply::Out<'_, C, H>,
        range: ops::Range<u64>,
    ) -> reply::Sent {
        match self {
            Self::Here(text) => {
                use crate::reply::{Load, Part};
                let part = Part::new(text.clone(), range);
                out.page().file(part.map_or(Load::Fixed(b""), Load::Part))
            }
            Self::Disk(file) => {
                use crate::files::Rest;
                out.page().goes(Rest { file, range })
            }
        }
    }
}
