use dope::queue;
use dope_manifold::io;
use o3::data::bytes::{self, write};
use sark::reply;
use std::{cell, task};

struct Bare<'a>(&'a cell::Cell<Option<reply::Lead>>);

impl<'a> reply::Plan for Bare<'a> {
    const WIRE: reply::Wire = reply::Wire::One;

    #[inline(always)]
    fn front(&self, _: reply::Lead) -> impl write::Phrase + use<'a> {
        ""
    }

    #[inline(always)]
    fn gap(&self, _: reply::Place, _: u64) -> impl write::Phrase + use<'a> {
        ""
    }

    #[inline(always)]
    fn seal(&self, _: &mut reply::Sheet<'_>, lead: reply::Lead, _: reply::Seal) {
        self.0.set(Some(lead));
    }
}

/// the free bytes of a window, if there are any, and who is answered
pub(crate) type Where<'a, 's> = (Option<&'a mut queue::Space<'s>>, &'a io::Seen<'a, 'a>);

/// what of an answer has found no room yet
#[derive(Default)]
pub(crate) struct Piece(Option<bytes::Rest<reply::Owed>>);

impl Piece {
    #[inline(always)]
    pub(crate) fn lay<M>(
        value: impl sark::Response<M>,
        carrier: impl reply::Plan,
        lead: &cell::Cell<Option<reply::Lead>>,
        (mut space, seen): Where<'_, '_>,
    ) -> sark::Result<Option<reply::Owed>> {
        use sark::reply::{More, Offer, Out, Pen};
        let pen = Pen {
            terms: None,
            press: None,
            carrier,
            offer: Offer::default(),
            seen,
        };
        let mut end = 0;
        let own = space
            .as_mut()
            .map(|space| queue::Space::new(space.lend().rest(), &mut end));
        let sheet = own.map_or_else(reply::Sheet::default, reply::Sheet::from);
        let more = More::from(value.send(Out::new(pen, sheet)));
        if let Some(lead) = lead.get()
            && lead.status.is_error()
        {
            return Err(more.error.unwrap_or_else(|| lead.status.into()));
        }
        if more.is_lost {
            use sark::Refusal;
            return Err(more.error.unwrap_or_else(|| Refusal::Busy.into()));
        }
        if more.then.is_some() {
            use sark::Status;
            let cause = "a large file goes out as the answer of a page, not as a piece of one";
            return Err(Status::INTERNAL_SERVER_ERROR.cause(cause));
        }
        if let Some(space) = space {
            let _counts = space.cut(end as usize);
        }
        Ok(more.text)
    }

    pub(crate) fn write<M>(
        value: impl sark::Response<M>,
        place: Where<'_, '_>,
    ) -> sark::Result<(Self, &'static reply::Media)> {
        use sark::reply::BLANK;
        let lead = cell::Cell::new(None);
        let rest = Self::lay(value, Bare(&lead), &lead, place)?;
        let media = lead.get().map_or(&BLANK, |lead| lead.media);
        Ok((Self(rest.map(Into::into)), media))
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
