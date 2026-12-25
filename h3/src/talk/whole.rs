use crate::talk;
use dope_manifold::io;
use sark::{head, reply, request};
use std::rc;

/// a request whose body has been gathered
pub(crate) struct Whole<'x, 't, 'w, 'd, A: sark::App<'d>, O> {
    pub site: &'x mut talk::Site<'t, 'w, 'd, A>,
    pub out: &'x mut O,
    pub req: request::Request<'x>,
    pub offer: reply::Offer,
    pub refusal: Option<sark::Refusal>,
}

impl<'x, 'w, 'd, A, O> Whole<'x, '_, 'w, 'd, A, O>
where
    A: sark::App<'d>,
    O: io::Out<'w, reply::Owed>,
{
    /// the page that waited, by what it kept or by its path
    pub(crate) fn go(self, held: Option<A::Held>, kept: &head::Kept) -> crate::Result<talk::Went> {
        match held {
            Some(held) => A::whole(held, self),
            None => A::route(self.req.head.verb, kept.found(), self),
        }
    }

    fn run<'a, P: sark::Page<'d, A>>(
        self,
        page: P,
        asks: <P::Asks<'a> as head::Fields<'a>>::Slots,
        link: Option<&'a rc::Rc<sark::Link>>,
    ) -> crate::Result<talk::Went>
    where
        'x: 'a,
    {
        let req = request::Request { link, ..self.req };
        match self.refusal {
            Some(refusal) => self.site.refuse::<P>(self.out, &req, refusal, self.offer),
            None => self.site.run(self.out, page, &req, asks, self.offer),
        }
    }
}

impl<'w, 'd, A, O> sark::Visit<'d, A> for Whole<'_, '_, 'w, 'd, A, O>
where
    A: sark::App<'d>,
    O: io::Out<'w, reply::Owed>,
{
    type Out = crate::Result<talk::Went>;

    fn page<P: sark::Page<'d, A>>(self, page: P) -> crate::Result<talk::Went> {
        if const { !P::SHAPE.is_whole() } {
            return Err(crate::Code::Internal);
        }
        let link = P::SHAPE.link(reply::Wire::Three);
        let asks = self.req.head.read::<P::Asks<'_>>();
        self.run(page, asks, link.as_ref())
    }

    fn miss(self, refusal: sark::Refusal) -> crate::Result<talk::Went> {
        self.site.tell(self.out, refusal, self.offer)
    }
}

impl<'w, 'd, A, O> sark::Again<'d, A> for Whole<'_, '_, 'w, 'd, A, O>
where
    A: sark::App<'d>,
    O: io::Out<'w, reply::Owed>,
{
    type Out = crate::Result<talk::Went>;

    fn page<P: sark::Page<'d, A>>(self, page: P, held: P::Held) -> crate::Result<talk::Went> {
        if const { !P::HOLDS } {
            return Err(crate::Code::Internal);
        }
        let link = P::SHAPE.link(reply::Wire::Three);
        let asks = <P::Asks<'_> as head::Fields<'_>>::give(held);
        self.run(page, asks, link.as_ref())
    }
}
