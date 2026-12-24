use crate::{
    frame, line, shared,
    talk::{self, whole},
};
use dope::timer;
use dope_manifold::{io, keep};
use sark::{head, pack::rows, request};
use std::{num, rc};

/// the requests whose body has not come, and where each goes when it has
pub(crate) struct Later<'x, 't, 's, 'd, A: sark::App<'d>, T> {
    pub(crate) site: &'x mut talk::Site<'t, 's, 'd, A, T>,
    pub(crate) waits: &'x mut crate::Waits<A::Held>,
}

impl<'t, 'd, A, T> Later<'_, 't, '_, 'd, A, T>
where
    A: sark::App<'d>,
    T: io::Pace,
    A::Host: keep::Lent<shared::Slot<'d, A>>,
{
    /// its place is taken now, its row comes with its page; so much of its head it may keep itself
    #[inline(always)]
    pub(super) fn stand(
        &mut self,
        (fresh, asker): (line::Fresh, talk::Asker),
        (held, letters): (crate::Held<A::Held>, usize),
        (size, expect): (crate::Size, bool),
    ) -> crate::Went {
        // the place of a stream pays for a short one
        const SHORT: usize = 1 << 10;
        let site = &mut *self.site;
        let mut parts = None;
        if letters > SHORT {
            parts = crate::Parts::lent(&mut self.waits.spare, letters, site.seen);
            if parts.is_none() {
                return crate::Went::Cut(crate::Code::Refused);
            }
        }
        let Some(seat) = site.work.seat(site.seen) else {
            return crate::Went::Cut(crate::Code::Refused);
        };
        let since = site.seen.now;
        let wait = crate::Wait::new((held, seat), asker.offer, (size, since), parts);
        self.waits.push(fresh, wait, T::READ);
        if expect && let Err(code) = site.urge(asker.stream) {
            return crate::Went::Cut(code);
        }
        crate::Went::Done
    }

    /// the page reads its head when its body is here
    pub(super) fn gather<P: sark::Page<'d, A>>(
        &mut self,
        (sound, head): (rows::Sound<'_>, &head::Head<'_>),
        (near, size): (Option<&[u8]>, crate::Size),
        (fresh, asker): (line::Fresh, talk::Asker),
        all: bool,
    ) -> crate::Went {
        let site = &mut *self.site;
        let (spare, seen) = (&mut site.host.spare, site.seen);
        let (top, most) = ((head, near.unwrap_or_default()), P::SHAPE.most);
        let kept = match sound.keep::<P::Asks<'_>>(spare, top, (most, all), seen) {
            Ok(kept) => kept,
            // no page was asked yet: its peer may send it again
            Err(_none) if near.is_none() => return crate::Went::Cut(crate::Code::Refused),
            Err(refusal) => {
                let req = request::Request::new(head, request::Body::NONE, site.peer);
                return site.refuse::<P>(&req, refusal, asker);
            }
        };
        if near.is_some() {
            return self.again((asker, timer::Span::ZERO), kept, None, None);
        }
        let held = crate::Held::Head(kept, P::WAITS);
        self.stand((fresh, asker), (held, 0), (size, head.body.expect))
    }

    /// a part of a body, if there is a page that waits for all of it
    #[inline(always)]
    pub(crate) fn came(
        &mut self,
        stream: num::NonZeroU32,
        data: frame::Data<'t>,
    ) -> Option<crate::Went> {
        let line = &mut self.waits.line;
        let (at, wait) = line.find(stream)?;
        if data.is_last
            && wait.is_whole(data.body)
            && let Some((_, wait)) = line.take(at)
        {
            return Some(self.goes((stream, true), wait, Some(data.body)));
        }
        Some(self.keep(stream, at, data))
    }

    /// it is not all of it, or its page cannot read it where it lies
    #[inline(never)]
    fn keep(&mut self, stream: num::NonZeroU32, at: usize, data: frame::Data<'t>) -> crate::Went {
        let site = &mut *self.site;
        let Some(wait) = self.waits.line.get_mut(at) else {
            return crate::Went::Cut(crate::Code::Internal);
        };
        let spare = (&mut self.waits.spare, &mut site.host.spare);
        let is_over = match wait.push(spare, (site.seen, &site.input), data) {
            Ok(is_over) => is_over,
            Err(code) => return crate::Went::Cut(code),
        };
        if !is_over {
            if let Some(more) = wait.lacks(&site.shared.trunk.pile) {
                use crate::Frame;
                let frame = Frame::window(Some(stream), more);
                if site.space.put(&frame).is_err() {
                    return crate::Went::Cut(crate::Code::Internal);
                }
                wait.give(more);
            } else if wait.is_short() {
                self.waits.is_short = true;
            }
            return crate::Went::Done;
        }
        let Some((_, wait)) = self.waits.line.take(at) else {
            return crate::Went::Cut(crate::Code::Internal);
        };
        match self.goes((stream, data.is_last), wait, None) {
            // more of its body is on its way: its peer hears at once that nobody reads
            crate::Went::Early(_) => crate::Went::Cut(crate::Code::Done),
            went => went,
        }
    }

    /// who waited goes on: its body is `part`, or was kept part by part, or it is refused
    #[inline(always)]
    fn goes(
        &mut self,
        (stream, is_last): (num::NonZeroU32, bool),
        wait: crate::Wait<A::Held>,
        part: Option<&'t [u8]>,
    ) -> crate::Went {
        let site = &mut *self.site;
        let mut asker = talk::Asker {
            stream,
            cap: None,
            is_last,
            offer: wait.offer,
        };
        let (mut refusal, mut kept) = (None, None);
        if let Some(parts) = wait.parts.as_deref() {
            asker.cap = parts.cap;
            refusal = parts.refusal;
            kept = parts.kept.as_ref();
        }
        site.seat = Some(wait.seat);
        let age = site.seen.now.since(wait.since);
        let went = match wait.held {
            crate::Held::Head(top, _) => self.again((asker, age), top, part, refusal),
            crate::Held::Asks(held) => match refusal {
                Some(refusal) => {
                    let req =
                        &request::Request::new(&head::Head::NONE, request::Body::NONE, site.peer);
                    let late = whole::Late { site, asker, req };
                    A::whole(held, whole::Over { late, refusal })
                }
                None => {
                    use crate::talk::whole::Whole;
                    let visitor = Whole {
                        site,
                        asker,
                        age,
                        part: part.unwrap_or_default(),
                        kept,
                    };
                    A::whole(held, visitor)
                }
            },
        };
        self.site.rise();
        if let Some(parts) = wait.parts {
            self.clear(stream, parts);
        }
        went
    }

    /// what came with its parts goes home, and its room when its stream is over
    #[inline(never)]
    fn clear(&mut self, stream: num::NonZeroU32, mut parts: Box<crate::Parts>) {
        use sark::Room;
        use std::mem::take;
        let site = &mut *self.site;
        if let Some(kept) = parts.kept.take() {
            site.host.spare.give(kept);
        }
        let room = take(&mut parts.room);
        parts.loan = None;
        self.waits.spare = Some(parts);
        if let Room::Has(_) = room
            && let Ok(Some(at)) = site.shared.roll.find(stream)
            && let Some(row) = site.work.at(at.into())
        {
            row.own.own.room = room;
        }
    }

    /// the way to the page once more, by the head that was kept
    #[inline(never)]
    fn again(
        &mut self,
        (asker, age): (talk::Asker, timer::Span),
        kept: rc::Rc<head::Kept>,
        near: Option<&[u8]>,
        refusal: Option<sark::Refusal>,
    ) -> crate::Went {
        let site = &mut *self.site;
        let head = kept.head();
        let body = near.map_or_else(|| (&kept).into(), request::Body::new);
        let req = &request::Request::new(&head, body.after(age), site.peer);
        let (verb, found) = (head.verb, kept.found());
        let late = whole::Late {
            site: &mut *site,
            asker,
            req,
        };
        let went = match refusal {
            None => A::route(verb, found, late),
            Some(refusal) => A::route(verb, found, whole::Over { late, refusal }),
        };
        site.host.spare.give(kept);
        went
    }
}
