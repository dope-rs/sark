use o3::data::bytes::write;
use sark::reply;
use sark_ws::frame;
use std::cell;

pub(super) struct Head<'a>(pub(super) &'a cell::Cell<Option<reply::Lead>>);

impl<'a> reply::Plan for Head<'a> {
    const WIRE: reply::Wire = reply::Wire::One;
    const EXACT: bool = true;

    #[inline(always)]
    fn front(&self, lead: reply::Lead) -> impl write::Phrase + use<'a> {
        use sark::reply::BYTES;
        use std::ptr::eq;
        self.0.set(Some(lead));
        let kind = if eq(lead.media, &BYTES) {
            frame::Kind::Binary
        } else {
            frame::Kind::Text
        };
        kind.head(match lead.size {
            reply::Size::Known(size) => size as usize,
            reply::Size::Later(_) | reply::Size::Open | reply::Size::None => 0,
        })
    }

    #[inline(always)]
    fn gap(&self, _: reply::Place, _: u64) -> impl write::Phrase + use<'a> {
        ""
    }

    #[inline(always)]
    fn seal(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead, seal: reply::Seal) {
        if !matches!(lead.size, reply::Size::Later(_)) {
            return;
        }
        let ([_, short], more) = frame::Kind::Text.head(seal.size);
        sheet.text()[seal.at - 1] = short;
        if let (None, None) = more {
            return;
        }
        let end = sheet.size();
        sheet.run(more);
        let count = sheet.size() - end;
        sheet.text()[seal.at..].rotate_right(count);
    }
}
