use crate::{files, head, reply};
use o3::data::bytes::write;

/// what a head tells of its body
#[derive(Clone, Copy, Debug)]
pub struct Lead {
    pub status: crate::Status,
    pub media: &'static reply::Media,
    /// `None`: there was no choice; `Some(Plain)`: sent as it is, but others were possible, so `vary`
    pub coding: Option<head::Coding>,
    pub size: reply::Size,
    /// it is a file, and its wire says so line by line
    pub mark: Option<files::Mark>,
}

static GZIP: reply::Line = coded(head::Coding::Gzip);
static BROTLI: reply::Line = coded(head::Coding::Brotli);
static VARY: reply::Line = reply::Line::new(head::Name::new("vary"), "accept-encoding");

const fn coded(coding: head::Coding) -> reply::Line {
    reply::Line::new(head::Name::new("content-encoding"), coding.name())
}

impl Lead {
    /// its type and its coding on HTTP/1.1, up to a length that stands behind them
    #[inline(always)]
    pub fn one(self) -> impl write::Phrase {
        let kind = self.media.one(self.coding);
        let is_told = matches!(self.size, reply::Size::Later(_) | reply::Size::Known(_));
        let whole = is_told.then_some(&kind.text);
        (whole, (!is_told).then_some(kind.text.prefix(kind.size)))
    }

    /// line by line on HTTP/2, whose peer keeps each for itself
    #[inline(always)]
    pub fn two(self) -> [Option<&'static reply::Line>; 3] {
        let coding = match self.coding {
            Some(head::Coding::Gzip) => Some(&GZIP),
            Some(head::Coding::Brotli) => Some(&BROTLI),
            Some(head::Coding::Plain) | None => None,
        };
        let vary = self.coding.is_some().then_some(&VARY);
        [self.media.line.as_ref(), coding, vary]
    }

    #[inline(always)]
    pub fn three(self) -> impl write::Phrase {
        self.media.three(self.coding)
    }

    pub(in crate::reply) const fn status(self, status: crate::Status) -> Self {
        Self { status, ..self }
    }

    pub(crate) const fn new(
        status: crate::Status,
        media: &'static reply::Media,
        size: reply::Size,
    ) -> Self {
        Self {
            status,
            media,
            coding: None,
            size,
            mark: None,
        }
    }

    pub(in crate::reply) const fn coded(self, coding: head::Coding) -> Self {
        Self {
            coding: Some(coding),
            ..self
        }
    }
}
