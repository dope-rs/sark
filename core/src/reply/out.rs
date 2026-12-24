use crate::{files, head, reply};
use std::{cell, rc};

/// what an answer is written to: a status, headers and trailers first, then one body
pub struct Out<'a, C, H = (), T = ()> {
    pen: reply::Pen<'a, C>,
    headers: H,
    trailers: T,
    status: crate::Status,
}

impl<'a, 'r, P: reply::Plan, R: reply::Room<'r>> Out<'a, reply::Way<'r, P, R>> {
    #[inline(always)]
    pub fn new(pen: reply::Pen<'a, P>, room: R) -> Self {
        Self {
            pen: pen.to(room),
            headers: (),
            trailers: (),
            status: crate::Status::OK,
        }
    }
}

impl<'a, C: reply::Carrier, H: reply::Headers, T: reply::Headers> Out<'a, C, H, T> {
    #[inline(always)]
    pub fn along<L>(
        self,
        lines: L,
        note: &'a cell::Cell<Option<reply::Note>>,
    ) -> Out<'a, reply::Along<'a, C, L>, H, T> {
        Out {
            pen: self.pen.along(lines, note),
            headers: self.headers,
            trailers: self.trailers,
            status: self.status,
        }
    }

    #[inline(always)]
    pub fn status(self, status: crate::Status) -> Self {
        Self { status, ..self }
    }

    #[inline(always)]
    pub fn with<N: reply::Headers>(self, headers: N) -> Out<'a, C, (H, N), T> {
        Out {
            pen: self.pen,
            headers: (self.headers, headers),
            trailers: self.trailers,
            status: self.status,
        }
    }

    #[inline(always)]
    pub fn trailers<N: reply::Headers>(self, trailers: N) -> Out<'a, C, H, (T, N)> {
        Out {
            pen: self.pen,
            headers: self.headers,
            trailers: (self.trailers, trailers),
            status: self.status,
        }
    }

    pub const fn wire(&self) -> reply::Wire {
        C::WIRE
    }

    pub(crate) const fn wants(&self) -> (reply::Offer, Option<head::Terms<'a>>) {
        (self.pen.offer, self.pen.terms)
    }

    /// nothing more is said beside the body: the plan and the room come apart, each is there once
    #[inline(always)]
    pub(crate) fn page(self) -> reply::Page<'a, C, H, T> {
        let (pen, room) = self.pen.part();
        reply::Page {
            pen,
            room,
            headers: self.headers,
            trailers: self.trailers,
            status: self.status,
        }
    }

    #[inline(always)]
    pub fn json<M>(self, value: &(impl crate::Encode<M> + ?Sized)) -> reply::Sent {
        use crate::reply::body::json::Json;
        self.write(Json(value))
    }

    #[inline(always)]
    pub fn write<B: reply::Body<M>, M>(self, body: B) -> reply::Sent {
        self.page().write(body)
    }

    #[inline(always)]
    pub fn whole(self, whole: &'static reply::Whole) -> reply::Sent {
        self.page().whole(whole)
    }

    pub fn blank(self) -> reply::Sent {
        self.page().blank()
    }

    /// no body at all, which needs a length only where the wire has no end of its own
    pub fn empty(self, media: &'static reply::Media) -> reply::Sent {
        use crate::reply::Size;
        let has_end = const { !matches!(C::WIRE, reply::Wire::One) };
        let size = if has_end { Size::None } else { Size::Known(0) };
        self.page().bare(media, size)
    }

    /// nothing is said before the file of this answer stands open
    pub(crate) fn later(self, asset: rc::Rc<files::Asset>, coding: head::Coding) -> reply::Sent {
        use crate::{
            files::Later,
            reply::{Lines, Plan as _, Sheet, Then},
        };
        let page = self.page();
        if page.pen.carrier.is_open() {
            return page.blank();
        }
        let mut lines = Sheet::default();
        page.headers.write(&mut Lines::new(C::WIRE, &mut lines));
        let later = Later {
            asset,
            coding,
            status: page.status,
            lines: lines.into(),
            file: None,
        };
        reply::Sent::Near(0).then(Some(Then::Later(later)))
    }

    pub(crate) fn open(self, media: &'static reply::Media) -> reply::Opened {
        self.page().open(media)
    }

    pub fn load(self, media: &'static reply::Media, load: reply::Load) -> reply::Sent {
        self.page().load(media, load)
    }
}
