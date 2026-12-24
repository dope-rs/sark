use crate::{head, reply, request};
use std::ops;

pub trait Page<'d, A: crate::App<'d>>: Copy {
    const SHAPE: crate::Shape;
    const ROUTE: &'static str;
    const WAITS: bool;

    /// can the page wait for its body without its head
    const HOLDS: bool = false;

    /// is the part of its path a number that it takes as such
    const OPEN: bool = false;

    /// does it want its head whole
    const KEEPS: bool = {
        use crate::head::Fields;
        Self::SHAPE.flows || <Self::Asks<'d> as Fields<'d>>::LINES
    };

    /// is it called with the letters of its head, or when its body is here
    const READS: bool = Self::KEEPS || Self::SHAPE.body.is_some() && !Self::HOLDS;

    /// can its answer be the body that has come
    const ECHOES: bool = false;

    type Held;
    type Asks<'a>: head::Fields<'a, Held = Self::Held>;

    fn hold(self, _: Self::Held) -> Option<A::Held> {
        None
    }

    /// what of its head is refused only when its body is whole
    #[inline(always)]
    fn late(_: &head::Head<'_>) -> Result<(), crate::Refusal> {
        Ok(())
    }

    fn refuse<C: reply::Carrier>(
        _: &mut A::Host,
        _: &request::Request<'_>,
        refusal: crate::Refusal,
        out: reply::Out<'_, C>,
    ) -> reply::Sent {
        use crate::Response as _;
        refusal.send(out)
    }

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        host: &mut A::Host,
        seat: impl Into<Option<crate::Seat<'w, 'd, A::Work>>>,
        request: &request::Request<'a>,
        asks: <Self::Asks<'a> as head::Fields<'a>>::Slots,
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<crate::Wait, reply::Sent>
    where
        'd: 'w,
        A::Work: 'w;
}
