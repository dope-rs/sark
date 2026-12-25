use crate::{line, shared, talk};
use dope_manifold::{io, keep};
use sark::{head, pack::rows, request};

struct Heard<'x> {
    sound: rows::Sound<'x>,
    query: &'x mut rows::Pad,
    stream: line::Fresh,
    is_last: bool,
}

/// a head that was heard this moment, on its way to its page
pub(crate) struct Ask<'x, 't, 's, 'd, A: sark::App<'d>, T> {
    wave: &'x mut crate::Wave<'t, 's, 'd, A, T>,
    heard: &'x mut Heard<'x>,
}

impl<'d, A, T> Ask<'_, '_, '_, 'd, A, T>
where
    A: sark::App<'d>,
    T: io::Pace,
    A::Host: keep::Lent<shared::Slot<'d, A>>,
{
    #[inline(always)]
    pub(crate) fn hear(
        wave: &mut crate::Wave<'_, '_, 'd, A, T>,
        stream: line::Fresh,
        is_last: bool,
        (section, query): (&rows::Section<'_>, &mut rows::Pad),
    ) -> crate::Went {
        let sound = match section.sound() {
            Ok(sound) => sound,
            Err(fault) => {
                let site = &mut wave.site;
                return site.wrong(stream.get(), is_last, (fault, section.size()));
            }
        };
        if is_last && sound.length().is_some_and(|length| length != 0) {
            return match section.check(query) {
                Ok(()) => crate::Went::Cut(crate::Code::Protocol),
                Err(fault) => wave.site.wrong(stream.get(), is_last, (fault, 0)),
            };
        }
        let heard = &mut Heard {
            sound,
            query,
            stream,
            is_last,
        };
        let ask = Ask { wave, heard };
        match sound.route() {
            Some((verb, found)) => A::route(verb, found, ask),
            None => ask.star(),
        }
    }

    #[inline(always)]
    fn asker(&self, packs: bool, accept: head::Accept) -> talk::Asker {
        use sark::reply::Offer;
        talk::Asker {
            stream: self.heard.stream.get(),
            cap: None,
            is_last: self.heard.is_last,
            offer: Offer {
                packs,
                accept,
                is_silent: self.heard.sound.is_silent(),
            },
        }
    }

    #[cold]
    fn star(self) -> crate::Went {
        let asker = self.asker(false, self.heard.sound.accept());
        self.wave.site.send((), asker)
    }

    /// refused before it is called, by the letters of its request
    #[cold]
    #[inline(never)]
    fn deny<P: sark::Page<'d, A>>(self, refusal: sark::Refusal) -> crate::Went {
        let asker = self.asker(false, self.heard.sound.accept());
        let site = &mut self.wave.site;
        let head = match self.heard.sound.letters(self.heard.query) {
            Ok(head) => head,
            Err(fault) => return site.wrong(asker.stream, asker.is_last, (fault, 0)),
        };
        let req = request::Request::new(&head, request::Body::NONE, site.peer);
        site.refuse::<P>(&req, refusal, asker)
    }

    /// the page has all of its head, only its body may lack
    #[inline(always)]
    fn keeps<'a, P: sark::Page<'d, A>>(
        wave: &mut crate::Wave<'_, '_, 'd, A, T>,
        page: P,
        (sound, asks, body): (
            rows::Sound<'_>,
            <P::Asks<'a> as head::Fields<'a>>::Slots,
            &head::Notice<'_>,
        ),
        (fresh, asker): (line::Fresh, talk::Asker),
    ) -> crate::Went {
        use sark::{Again as _, head::Fields as _};
        let Some(held) = P::Asks::hold(asks) else {
            return crate::Went::Cut(crate::Code::Internal);
        };
        let size = crate::Size::new(body.length, P::SHAPE.most);
        match wave.near(asker, size, body.expect) {
            Err(code) => crate::Went::Cut(code),
            Ok(None) => match page.hold(held) {
                Some(held) => {
                    let held = (crate::Held::Asks(held), sound.size());
                    wave.later()
                        .stand((fresh, asker), held, (size, body.expect))
                }
                None => crate::Went::Cut(crate::Code::Internal),
            },
            Ok(Some(part)) => {
                use crate::talk::whole::Whole;
                use dope::timer::Span;
                let whole = Whole {
                    age: Span::ZERO,
                    site: &mut wave.site,
                    asker: talk::Asker {
                        is_last: true,
                        ..asker
                    },
                    part,
                    kept: None,
                };
                whole.page(page, held)
            }
        }
    }

    /// its head is refused, but not before its body is whole
    #[cold]
    #[inline(never)]
    fn sour<'a, P: sark::Page<'d, A>>(
        wave: &mut crate::Wave<'_, '_, 'd, A, T>,
        page: P,
        (sound, asks): (rows::Sound<'_>, <P::Asks<'a> as head::Fields<'a>>::Slots),
        refusal: sark::Refusal,
        (fresh, mut asker): (line::Fresh, talk::Asker),
    ) -> crate::Went {
        use sark::head::Fields as _;
        let head = &sound.head();
        let expect = head.body.expect;
        let size = crate::Size::new(head.body.length, P::SHAPE.most);
        let near = match wave.near(asker, size, expect) {
            Ok(near) => near,
            Err(code) => return crate::Went::Cut(code),
        };
        asker.is_last |= near.is_some();
        let held = P::Asks::hold(asks);
        if !asker.is_last
            && let Some(held) = held.and_then(|held| page.hold(held))
        {
            let held = (crate::Held::Asks(held), sound.size());
            let went = wave.later().stand((fresh, asker), held, (size, expect));
            if let crate::Went::Done = went
                && let Some(wait) = wave.waits.line.last()
            {
                wait.parts(&mut wave.waits.spare).refusal = Some(refusal);
            }
            return went;
        }
        let req = request::Request::new(head, request::Body::NONE, wave.site.peer);
        wave.site.refuse::<P>(&req, refusal, asker)
    }

    /// a page that is not called at one go: the letters of its request, its body, its head kept
    #[inline(never)]
    fn late<P: sark::Page<'d, A>>(self, page: P) -> crate::Went {
        use sark::Around as _;
        let shape = P::SHAPE;
        let sound = self.heard.sound;
        let mut asker = self.asker(shape.packs, sound.accept());
        let (wave, fresh) = (self.wave, self.heard.stream);
        let head = match sound.letters(self.heard.query) {
            Ok(head) => head,
            Err(fault) => return wave.site.wrong(asker.stream, asker.is_last, (fault, 0)),
        };
        let head = &head;
        let site = &mut wave.site;
        let req = request::Request::new(head, request::Body::NONE, site.peer);
        let has_body = !asker.is_last;
        if let Err(refusal) =
            A::Around::admit::<P>(&mut site.host.app, &req, has_body, site.seen.now)
        {
            asker.offer.packs = false;
            return site.refuse::<P>(&req, refusal, asker);
        }
        if let Err(refusal) = P::late(head) {
            return site.refuse::<P>(&req, refusal, asker);
        }
        let all = P::KEEPS || shape.terms(head).is_some();
        let mut part = b"".as_slice();
        if const { P::SHAPE.is_whole() } {
            let size = crate::Size::new(head.body.length, shape.most);
            let near = match wave.near(asker, size, head.body.expect) {
                Ok(near) => near,
                Err(code) => return crate::Went::Cut(code),
            };
            asker.is_last |= near.is_some();
            match near {
                Some(near) if !P::WAITS => part = near,
                near => {
                    let mut later = wave.later();
                    return later.gather::<P>((sound, head), (near, size), (fresh, asker), all);
                }
            }
        }
        let site = &mut wave.site;
        if P::WAITS {
            site.seat = site.work.seat(site.seen);
            if site.seat.is_none() {
                return crate::Went::Cut(crate::Code::Refused);
            }
        }
        let went = site.keep(page, (sound, req, part), asker, all);
        site.rise();
        went
    }
}

impl<'d, A, T> sark::Visit<'d, A> for Ask<'_, '_, '_, 'd, A, T>
where
    A: sark::App<'d>,
    T: io::Pace,
    A::Host: keep::Lent<shared::Slot<'d, A>>,
{
    type Out = crate::Went;

    #[inline(never)]
    fn page<P: sark::Page<'d, A>>(self, page: P) -> crate::Went {
        use sark::{Around as _, reply::Wire};
        if const { P::READS } {
            return self.late(page);
        }
        let (sound, fresh) = (self.heard.sound, self.heard.stream);
        let head = sound.head();
        let link = P::SHAPE.link(Wire::Two);
        if const { P::SHAPE.terms } && head.terms().is_some() {
            return self.late(page);
        }
        let asker = self.asker(P::SHAPE.packs, head.accept);
        let site = &mut self.wave.site;
        let asks = match sound.asks::<A, P>(self.heard.query) {
            Ok(asks) => asks,
            Err(fault) => return site.wrong(asker.stream, asker.is_last, (fault, 0)),
        };
        let mut req = request::Request::new(&head, request::Body::NONE, site.peer);
        let has_body = !asker.is_last;
        if let Err(refusal) =
            A::Around::admit::<P>(&mut site.host.app, &req, has_body, site.seen.now)
        {
            drop(asks);
            return self.deny::<P>(refusal);
        }
        if let Err(refusal) = P::late(&head) {
            return Self::sour(self.wave, page, (sound, asks), refusal, (fresh, asker));
        }
        if const { P::HOLDS } {
            let head = (sound, asks, &head.body);
            return Self::keeps(self.wave, page, head, (fresh, asker));
        }
        req.link = link.as_ref();
        site.call(page, (&req, None), asks, asker)
    }

    fn miss(self, refusal: sark::Refusal) -> crate::Went {
        let sound = self.heard.sound;
        let asker = self.asker(false, sound.accept());
        let site = &mut self.wave.site;
        match sound.letters(self.heard.query) {
            Ok(_head) => site.send(refusal, asker),
            Err(fault) => site.wrong(asker.stream, asker.is_last, (fault, 0)),
        }
    }
}
