use crate::{flow::left, ws};
use dope_manifold::io;
use sark::reply;
use sark_ws::frame;

/// a message in its frame, whose length is put right behind it if nobody knew that before
#[inline(always)]
fn say<M>(
    piece: impl crate::Piece<M>,
    (space, seen): left::Where<'_, '_>,
) -> sark::Result<Option<reply::Owed>> {
    use crate::flow::left::Left;
    use sark::reply::BYTES;
    use std::ptr::eq;
    let kind = if eq(piece.media(), &BYTES) {
        frame::Kind::Binary
    } else {
        frame::Kind::Text
    };
    let size = piece.size();
    let mut sheet = Left::sheet(space);
    let more = piece.write(&mut sheet, kind.head(size.unwrap_or_default()))?;
    if size.is_none() {
        settle(&mut sheet, more.as_ref());
    }
    Left::owe(sheet, more, seen)
}

/// two bytes were laid for the head of this message; a long one has more of them
#[inline(always)]
fn settle(sheet: &mut reply::Sheet<'_>, more: Option<&reply::Load>) {
    const LAID: usize = 2;
    let end = sheet.size();
    let size = end - LAID + more.map_or(0, |more| more.as_ref().len());
    let ([_, short], long) = frame::Kind::Text.head(size);
    sheet.text()[LAID - 1] = short;
    if let (None, None) = long {
        return;
    }
    sheet.run(long);
    let count = sheet.size() - end;
    sheet.text()[LAID..].rotate_right(count);
}

/// what is said to the peer, from any place of the handler
#[derive(Clone, Copy)]
pub struct Sender<'s>(&'s sark::Link);

impl<'s> Sender<'s> {
    pub(super) const fn new(link: &'s sark::Link) -> Self {
        Self(link)
    }

    #[inline(always)]
    pub fn send<M, T: crate::Piece<M>>(&self, value: T) -> ws::Flush<'s> {
        let (link, way) = (self.0, self.0.way());
        if way == sark::Way::Shut {
            return ws::Flush::fail(sark::Status::GONE);
        }
        let sent = dope_fiber::Turn::space(|space, seen| {
            let space = (way == sark::Way::Open).then_some(space);
            ws::Flush::new(link, say(value, (space, seen)), seen)
        });
        sent.unwrap_or_else(|| ws::Flush::fail(sark::Status::CONFLICT))
    }

    pub fn close(&self, code: u16, reason: &str) -> ws::Flush<'s> {
        let Some(code) = sark_ws::Close::new(code) else {
            return ws::Flush::fail(sark::Status::BAD_REQUEST);
        };
        if reason.len() > sark_ws::Close::REASON {
            return ws::Flush::fail(sark::Status::CONTENT_TOO_LARGE);
        }
        if self.0.way() == sark::Way::Shut {
            return ws::Flush::fail(sark::Status::GONE);
        }
        match dope_fiber::Turn::space(|_space, seen| self.end((code, reason), seen)) {
            Some(Ok(())) => ws::Flush::DONE,
            Some(Err(none)) => ws::Flush::fail(none.status()),
            None => ws::Flush::fail(sark::Status::CONFLICT),
        }
    }

    /// says why it ends, and nothing behind that; without a place for the words it ends all the same
    pub(super) fn end(
        &self,
        (code, reason): (sark_ws::Close, &str),
        seen: &io::Seen<'_, '_>,
    ) -> Result<(), sark::Refusal> {
        let head = code.frame(reason.len());
        let words = reply::Load::from([&head, reason.as_bytes()].concat()).owe(seen);
        let told = words.and_then(|words| self.0.hold(words, seen));
        self.0.shut();
        told
    }
}
