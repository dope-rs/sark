use crate::{shared, talk};
use dope::timer;
use dope_manifold::{io, keep};
use sark::{head, reply, request};
use std::rc;

/// a request that has kept its arguments, with all of its body
pub(super) struct Whole<'x, 't, 's, 'd, A: sark::App<'d>, T> {
    pub(super) site: &'x mut talk::Site<'t, 's, 'd, A, T>,
    pub(super) asker: talk::Asker,
    /// how long it has waited
    pub(super) age: timer::Span,
    /// the body where it lies in the window, or as it was kept part by part
    pub(super) part: &'t [u8],
    pub(super) kept: Option<&'x rc::Rc<head::Kept>>,
}

/// a request that has waited, and whom its answer goes to
pub(super) struct Late<'x, 't, 's, 'd, A: sark::App<'d>, T> {
    pub(super) site: &'x mut talk::Site<'t, 's, 'd, A, T>,
    pub(super) asker: talk::Asker,
    pub(super) req: request::Request<'x>,
}

/// a request that is refused once it has waited
pub(super) struct Over<'x, 't, 's, 'd, A: sark::App<'d>, T> {
    pub(super) late: Late<'x, 't, 's, 'd, A, T>,
    pub(super) refusal: sark::Refusal,
}

impl<'d, A, T> sark::Again<'d, A> for Whole<'_, '_, '_, 'd, A, T>
where
    A: sark::App<'d>,
    T: io::Pace,
    A::Host: keep::Lent<shared::Slot<'d, A>>,
{
    type Out = crate::Went;

    #[inline(never)]
    fn page<P: sark::Page<'d, A>>(self, page: P, held: P::Held) -> crate::Went {
        use sark::{
            head::{Fields as _, Head},
            request::Body,
        };
        if const { !P::HOLDS } {
            return crate::Went::Cut(crate::Code::Internal);
        }
        let Self {
            site,
            asker,
            age,
            part,
            kept,
        } = self;
        let mut own = None;
        let body: Body<'_> = match kept {
            Some(kept) => kept.into(),
            None if P::WAITS => {
                let kept = own.insert(site.host.spare.body(part.len()));
                let from = (site.seen, &site.input);
                if head::Kept::push(kept, from, part).is_err() {
                    return crate::Went::Cut(crate::Code::Internal);
                }
                (&*kept).into()
            }
            None => Body::new(part),
        };
        let link = P::SHAPE.link(reply::Wire::Two);
        let mut req = request::Request::new(&Head::NONE, body.after(age), site.peer);
        req.link = link.as_ref();
        let went = site.call(page, (&req, None), P::Asks::give(held), asker);
        if let Some(own) = own {
            site.host.spare.give(own);
        }
        went
    }
}

impl<'d, A, T> sark::Visit<'d, A> for Late<'_, '_, '_, 'd, A, T>
where
    A: sark::App<'d>,
    T: io::Pace,
    A::Host: keep::Lent<shared::Slot<'d, A>>,
{
    type Out = crate::Went;

    fn page<P: sark::Page<'d, A>>(self, page: P) -> crate::Went {
        if const { !P::SHAPE.is_whole() || P::HOLDS } {
            return crate::Went::Cut(crate::Code::Internal);
        }
        let link = P::SHAPE.link(reply::Wire::Two);
        let Self { site, asker, req } = self;
        let req = request::Request {
            link: link.as_ref(),
            ..req
        };
        let terms = P::SHAPE.terms(req.head);
        site.call(page, (&req, terms), req.head.read::<P::Asks<'_>>(), asker)
    }

    fn miss(self, refusal: sark::Refusal) -> crate::Went {
        self.site.send(refusal, self.asker)
    }
}

impl<'d, A, T> sark::Again<'d, A> for Over<'_, '_, '_, 'd, A, T>
where
    A: sark::App<'d>,
    T: io::Pace,
    A::Host: keep::Lent<shared::Slot<'d, A>>,
{
    type Out = crate::Went;

    fn page<P: sark::Page<'d, A>>(self, _: P, _: P::Held) -> crate::Went {
        let Late { site, asker, req } = self.late;
        site.refuse::<P>(&req, self.refusal, asker)
    }
}

impl<'d, A, T> sark::Visit<'d, A> for Over<'_, '_, '_, 'd, A, T>
where
    A: sark::App<'d>,
    T: io::Pace,
    A::Host: keep::Lent<shared::Slot<'d, A>>,
{
    type Out = crate::Went;

    fn page<P: sark::Page<'d, A>>(self, _: P) -> crate::Went {
        let Late { site, asker, req } = self.late;
        site.refuse::<P>(&req, self.refusal, asker)
    }

    fn miss(self, refusal: sark::Refusal) -> crate::Went {
        self.late.miss(refusal)
    }
}
