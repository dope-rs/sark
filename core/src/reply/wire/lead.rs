use crate::{head, reply};
use o3::data::bytes::write;

/// what a head tells of its body
#[derive(Clone, Copy, Debug)]
pub struct Lead {
    pub status: crate::Status,
    pub media: &'static reply::Media,
    /// `None`: there was no choice; `Some(Plain)`: sent as it is, but others were possible, so `vary`
    pub coding: Option<head::Coding>,
    pub size: reply::Size,
}

impl Lead {
    /// its type and its coding on this wire, on HTTP/1.1 up to a length that stands behind them
    #[inline(always)]
    pub fn kind(self, wire: reply::Wire) -> impl write::Phrase {
        let kind = self.media.kind(wire, self.coding);
        let is_told = matches!(wire, reply::Wire::One)
            && matches!(self.size, reply::Size::Later(_) | reply::Size::Known(_));
        let whole = is_told.then_some(&kind.text);
        (whole, (!is_told).then_some(kind.text.prefix(kind.size)))
    }

    pub(in crate::reply) const fn new(
        status: crate::Status,
        media: &'static reply::Media,
        size: reply::Size,
    ) -> Self {
        Self {
            status,
            media,
            coding: None,
            size,
        }
    }

    pub(in crate::reply) const fn coded(self, coding: head::Coding) -> Self {
        Self {
            coding: Some(coding),
            ..self
        }
    }
}
