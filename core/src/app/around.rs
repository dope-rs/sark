use crate::{head, reply, request};
use dope::timer;
use std::ops;

/// what stands around every page of an application, and around what it has no page for
pub trait Around<'d, A: crate::App<'d>> {
    #[inline(always)]
    fn admit<P: crate::Page<'d, A>>(
        _: &mut A::Host,
        request: &request::Request<'_>,
        has_body: bool,
        _: timer::Tick,
    ) -> Result<(), crate::Refusal> {
        P::SHAPE.admit(request.head, has_body)
    }

    #[inline(always)]
    fn refuse<P: crate::Page<'d, A>, C: reply::Carrier>(
        host: &mut A::Host,
        request: &request::Request<'_>,
        refusal: crate::Refusal,
        out: reply::Out<'_, C>,
    ) -> reply::Sent {
        P::refuse(host, request, refusal, out)
    }

    #[inline(always)]
    fn call<'w, 'a, 'o, P: crate::Page<'d, A>, C: reply::Carrier>(
        page: P,
        host: &mut A::Host,
        seat: impl Into<Option<crate::Seat<'w, 'd, A::Work>>>,
        request: &request::Request<'a>,
        asks: <P::Asks<'a> as head::Fields<'a>>::Slots,
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<crate::Wait, reply::Sent>
    where
        'd: 'w,
        A::Work: 'w,
    {
        page.call(host, seat, request, asks, out)
    }

    #[inline(always)]
    fn miss<V: crate::Visit<'d, A>>(visit: V, refusal: crate::Refusal) -> V::Out {
        visit.miss(refusal)
    }
}

impl<'d, A: crate::App<'d>> Around<'d, A> for () {}
