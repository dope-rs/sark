use crate::talk;
use dope_manifold::io;
use sark::{head, reply, request};

/// a request whose body has been gathered
pub(crate) struct Whole<'x, 't, 'w, 'd, A: sark::App<'d>, R> {
    pub site: &'x mut talk::Site<'t, 'w, 'd, A>,
    pub room: R,
    pub req: &'x request::Request<'x>,
    pub offer: reply::Offer,
    pub refusal: Option<sark::Refusal>,
}

impl<'x, 'r, 'd, A: sark::App<'d>, R: io::Room<'r>> Whole<'x, '_, '_, 'd, A, R> {
    /// the page that waited, by what it kept or by its path
    pub(crate) fn go(self, held: Option<A::Held>, kept: &head::Kept) -> crate::Result<talk::Went> {
        match held {
            Some(held) => A::whole(held, self),
            None => A::route(self.req.head.verb, kept.found(), self),
        }
    }

    fn run<P: sark::Page<'d, A>>(
        self,
        page: P,
        asks: <P::Asks<'x> as head::Fields<'x>>::Slots,
    ) -> crate::Result<talk::Went> {
        match self.refusal {
            Some(refusal) => self
                .site
                .refuse::<P>(self.room, self.req, refusal, self.offer),
            None => self.site.run(self.room, page, self.req, asks, self.offer),
        }
    }
}

impl<'r, 'd, A: sark::App<'d>, R: io::Room<'r>> sark::Visit<'d, A> for Whole<'_, '_, '_, 'd, A, R> {
    type Out = crate::Result<talk::Went>;

    fn page<P: sark::Page<'d, A>>(self, page: P) -> crate::Result<talk::Went> {
        if const { !P::SHAPE.is_whole() } {
            return Err(crate::Code::Internal);
        }
        let asks = self.req.head.read::<P::Asks<'_>>();
        self.run(page, asks)
    }

    fn miss(self, refusal: sark::Refusal) -> crate::Result<talk::Went> {
        self.site.tell(self.room, refusal, self.offer)
    }
}

impl<'r, 'd, A: sark::App<'d>, R: io::Room<'r>> sark::Again<'d, A> for Whole<'_, '_, '_, 'd, A, R> {
    type Out = crate::Result<talk::Went>;

    fn page<P: sark::Page<'d, A>>(self, page: P, held: P::Held) -> crate::Result<talk::Went> {
        if const { !P::HOLDS } {
            return Err(crate::Code::Internal);
        }
        self.run(page, <P::Asks<'_> as head::Fields<'_>>::give(held))
    }
}
