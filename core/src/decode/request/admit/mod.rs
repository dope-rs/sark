use core::{convert::Infallible, ops::ControlFlow};

use crate::decode::{self, dispatch::Destination, request, state};

mod stop;
pub use stop::Stop;

/// Consumes the selected route's admission contract without erasing its guard capability.
pub trait Start<'d, R: decode::Decode<'d>>: Sized {
    type Stop<E: Destination<'d>>: Stop<'d, E>;

    fn admit<E: Destination<'d>>(
        self,
        router: &R,
        encode: E,
    ) -> ControlFlow<Self::Stop<E>, Admitted<'d, R::Prepared>>;
}

impl<'d, R, U> Start<'d, R> for request::Plain<U>
where
    R: decode::Decode<'d>,
    U: state::Admission<'d, R::Prepared, state::Admitted,
        Output = <<R::Prepared as request::Prepared<'d>>::Family as state::Family<'d, R::Prepared>>::State<state::Admitted>>,
{
    type Stop<E: Destination<'d>> = Infallible;

    fn admit<E: Destination<'d>>(
        self,
        _: &R,
        _: E,
    ) -> ControlFlow<Infallible,
        <<R::Prepared as request::Prepared<'d>>::Family as state::Family<'d, R::Prepared>>::State<state::Admitted>,
    > {
        ControlFlow::Continue(state::Admission::<'d, R::Prepared, state::Admitted>::admit(self.into_state()))
    }
}

impl<'d, R: decode::Guarded<'d>> Start<'d, R>
    for request::Guarded<R::Guarded<state::Routed>>
{
    type Stop<E: Destination<'d>> = Encoded<'d, E>;

    fn admit<E: Destination<'d>>(
        self,
        router: &R,
        encode: E,
    ) -> ControlFlow<Encoded<'d, E>, Admitted<'d, R::Prepared>> {
        router.try_admit::<_, _, state::Admitted>(self, encode)
    }
}

impl<'d, R, U> Start<'d, R>
    for request::Start<U, R::Guarded<state::Routed>>
where
    R: decode::Guarded<'d>,
    U: state::Admission<'d, R::Prepared, state::Admitted,
        Output = <<R::Prepared as request::Prepared<'d>>::Family as state::Family<'d, R::Prepared>>::State<state::Admitted>>,
{
    type Stop<E: Destination<'d>> = Encoded<'d, E>;

    fn admit<E: Destination<'d>>(
        self,
        router: &R,
        encode: E,
    ) -> ControlFlow<
        Encoded<'d, E>,
        <<R::Prepared as request::Prepared<'d>>::Family as state::Family<'d, R::Prepared>>::State<state::Admitted>,
    > {
        match self {
            Self::Plain(request) => ControlFlow::Continue(state::Admission::<'d, R::Prepared, state::Admitted>::admit(request.into_state())),
            Self::Guarded(request) => request.admit(router, encode),
        }
    }
}

type Admitted<'d, P> = <<P as request::Prepared<'d>>::Family as state::Family<'d, P>>::State<state::Admitted>;

pub(in crate::decode) type Encoded<'d, E> = Result<
    <E as Destination<'d>>::Output,
    <E as Destination<'d>>::Failure,
>;
