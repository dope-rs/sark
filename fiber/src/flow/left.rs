use dope::queue;
use dope_manifold::io;
use o3::data::bytes::{self, write};
use sark::reply;
use std::task;

/// the free bytes of a window, if there are any, and who is answered
pub(crate) type Where<'a, 's> = (Option<&'a mut queue::Space<'s>>, &'a io::Seen<'a, 'a>);

/// what of a piece has found no room yet
#[derive(Default)]
pub(crate) struct Left(Option<bytes::Rest<reply::Owed>>);

impl Left {
    #[inline(always)]
    pub(crate) fn sheet<'a>(space: Option<&'a mut queue::Space<'_>>) -> reply::Sheet<'a> {
        space.map_or_else(reply::Sheet::default, |space| space.lend().into())
    }

    /// a text that the sheet has no room for is not copied: it comes back, to go behind it
    #[inline(always)]
    pub(crate) fn keep(
        text: impl AsRef<[u8]> + Into<reply::Load>,
        out: &mut reply::Sheet<'_>,
        head: impl write::Phrase,
    ) -> Option<reply::Load> {
        let bytes = text.as_ref();
        if out.spare() < head.size() + bytes.len() {
            out.run(head);
            return Some(text.into());
        }
        out.run((head, bytes));
        None
    }

    /// what is behind the window has a place of its own from now on
    #[inline(always)]
    pub(crate) fn owe(
        sheet: reply::Sheet<'_>,
        more: Option<reply::Load>,
        seen: &io::Seen<'_, '_>,
    ) -> sark::Result<Option<reply::Owed>> {
        let left = match (sheet.finish(), more) {
            (Some(text), Some(more)) if !text.as_ref().is_empty() => {
                Some([text.as_ref(), more.as_ref()].concat().into())
            }
            (text, None) => text,
            (_, more) => more,
        };
        Ok(left.map(|text| text.owe(seen)).transpose()?)
    }

    #[inline(always)]
    pub(crate) fn lay<M>(
        piece: impl crate::Piece<M>,
        (space, seen): Where<'_, '_>,
    ) -> sark::Result<Self> {
        let mut sheet = Self::sheet(space);
        let more = piece.write(&mut sheet, "")?;
        let left = Self::owe(sheet, more, seen)?;
        Ok(Self(left.map(Into::into)))
    }

    pub(crate) fn text(&self) -> &[u8] {
        self.0.as_ref().map(AsRef::as_ref).unwrap_or_default()
    }

    pub(crate) fn pour(&mut self, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        if let Some(rest) = &mut self.0 {
            let count = turn.io.space.pour(rest.as_ref());
            rest.take(count);
            if !rest.as_ref().is_empty() {
                turn.io.full();
                return task::Poll::Pending;
            }
        }
        self.0 = None;
        task::Poll::Ready(())
    }
}
