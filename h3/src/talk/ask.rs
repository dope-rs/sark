use crate::talk;
use dope_manifold::io;
use sark::{pack::rows, reply};

/// a request whose page is looked for
pub(crate) struct Ask<'x, 't, 'w, 'd, A: sark::App<'d>, O> {
    site: &'x mut talk::Site<'t, 'w, 'd, A>,
    out: &'x mut O,
    sound: rows::Sound<'x>,
    query: &'x mut rows::Pad,
    is_bare: bool,
}

impl<'x, 't, 'w, 'd, A, O> Ask<'x, 't, 'w, 'd, A, O>
where
    A: sark::App<'d>,
    O: io::Out<'w, reply::Load>,
{
    /// `query` takes the letters of a query for a page that wants to see them
    pub(crate) fn go(
        site: &'x mut talk::Site<'t, 'w, 'd, A>,
        out: &'x mut O,
        section: &'x rows::Section<'x>,
        query: &'x mut rows::Pad,
    ) -> crate::Result<talk::Went> {
        let sound = match section.sound() {
            Ok(sound) => sound,
            Err(fault) => return site.fault(out, fault.into(), reply::Offer::default()),
        };
        if sound.is_tunnel() {
            return site.tell(out, sark::Refusal::Bad, reply::Offer::default());
        }
        let is_bare = site.is_bare();
        if is_bare && sound.length().is_some_and(|size| size != 0) {
            use crate::Code;
            let is_code = section.check(query).is_ok();
            return Err(if is_code { Code::Message } else { Code::Block });
        }
        let Some((verb, found)) = sound.route() else {
            let offer = reply::Offer::default();
            return match site.discard(sound.length()) {
                Ok(()) => site.tell(out, (), offer),
                Err(fault) => site.fault(out, fault, offer),
            };
        };
        let ask = Self {
            site,
            out,
            sound,
            query,
            is_bare,
        };
        A::route(verb, found, ask)
    }
}

impl<'w, 'd, A, O> sark::Visit<'d, A> for Ask<'_, '_, 'w, 'd, A, O>
where
    A: sark::App<'d>,
    O: io::Out<'w, reply::Load>,
{
    type Out = crate::Result<talk::Went>;

    fn page<P: sark::Page<'d, A>>(self, page: P) -> crate::Result<talk::Went> {
        use sark::{
            Around as _,
            request::{Body, Request},
        };
        let Self {
            site,
            out,
            sound,
            query,
            is_bare,
        } = self;
        let (kept, stored, far, mut asks, mut link);
        let shape = P::SHAPE;
        let near = sound.head();
        let is_asked = const { P::SHAPE.terms } && near.terms().is_some();
        let is_near = !P::READS && !is_asked;
        let offer = reply::Offer {
            packs: shape.packs,
            accept: near.accept,
            is_silent: near.verb == sark::Verb::Head,
        };
        let (peer, now) = (site.peer, site.seen.now);
        let bare = |head| Request::new(head, Body::NONE, peer);
        let mut data = b"".as_slice();
        let head = if is_bare && is_near {
            let admitted = A::Around::admit::<P>(site.app, &bare(&near), false, now);
            if let Err(refusal) = admitted.and_then(|()| P::late(&near)) {
                return site.deny::<P>(out, (sound, query), refusal, offer);
            }
            asks = match sound.asks::<A, P>(query) {
                Ok(asks) => Some(asks),
                Err(fault) => return site.fault(out, fault.into(), offer),
            };
            kept = None;
            &near
        } else {
            use sark::head::Head;
            (far, asks) = if is_near {
                match sound.asks::<A, P>(query) {
                    Ok(asks) => (near, Some(asks)),
                    Err(fault) => return site.fault(out, fault.into(), offer),
                }
            } else {
                match sound.letters(query) {
                    Ok(head) => (head, None),
                    Err(fault) => return site.fault(out, fault.into(), offer),
                }
            };
            let req = bare(&far);
            if let Err(refusal) = A::Around::admit::<P>(site.app, &req, !is_bare, now) {
                return site.refuse::<P>(out, &req, refusal, offer);
            }
            let more = match site.more(out, page, (sound, &req), &mut asks, offer) {
                Ok(more) => more,
                Err(told) => return told,
            };
            (kept, data) = (more.kept, more.data);
            stored = kept.as_ref().map(|kept| Head {
                target: far.target,
                ..kept.head()
            });
            stored.as_ref().unwrap_or(&far)
        };
        let body = kept.as_ref().map_or(Body::new(data), Into::into);
        let req = Request::new(head, body, peer);
        let asks = asks.unwrap_or_else(|| sound.read::<P::Asks<'_>>(head.target.query));
        let told = if const { P::SHAPE.flows } {
            link = None;
            site.flow(out.space(), page, (req, &mut link), asks, offer)
        } else {
            site.run(out, page, &req, asks, offer)
        };
        if let Some(kept) = kept {
            site.spare.give(kept);
        }
        told
    }

    fn miss(self, refusal: sark::Refusal) -> crate::Result<talk::Went> {
        let Self {
            site,
            out,
            sound,
            query,
            ..
        } = self;
        let offer = reply::Offer {
            is_silent: sound.verb() == sark::Verb::Head,
            ..reply::Offer::default()
        };
        match sound.letters(query) {
            Ok(_head) => site.tell(out, refusal, offer),
            Err(fault) => site.fault(out, fault.into(), offer),
        }
    }
}
