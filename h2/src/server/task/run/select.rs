use crate::server::{RoutedInput, Vacant};
use crate::{
    conn::{Error, event},
    frame::numbers,
    server::{
        RequestHead,
        lane::Plan,
        task::{Admitted, Connection, Request, Value, response, works::Router},
    },
};
use dope::core::driver::{route::Identity, schedule::app::Permit};
use dope::manifold::network::listener::conn::Id;
use o3::{alloc, depot::map};
use sark_core::{
    body::{admit, credit},
    manifold::{self, schedule::ControlTurn, stream::Boundary, task::response::StreamSlot},
};
use std::{convert::Infallible, ops::ControlFlow};

pub trait Select<'d, ID: Identity + 'd, const N: usize, const TASK: bool = true>:
    super::Family<'d> + Sized
{
    type Evidence: event::Evidence;
    type Registry;
    type Index;

    fn index(cap: map::Plan) -> Result<Self::Index, alloc::Error>;

    fn data<O: credit::Origin, X, const DATA: usize>(
        router: &mut Router<'_, Self, Self::Registry, Self::Index>,
        input: RoutedInput<'_, '_, '_, '_, '_, 'd, Self::Incoming<O>, O, X, N>,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        [(); DATA]: event::AtMostOne,
        X: Plan<'d, Conn = Id<'d, ID>, Evidence = Self::Evidence>,
        X::Report: super::Diagnostics<Id<'d, ID>, X::Mode, Self::Evidence, TASK>;

    fn select<O: credit::Origin, X, const LANE: usize>(
        router: &mut Router<'_, Self, Self::Registry, Self::Index>,
        input: RoutedInput<'_, '_, '_, '_, '_, 'd, Self::Incoming<O>, O, X, N>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        X: Plan<'d, Conn = Id<'d, ID>, Evidence = Self::Evidence>,
        X::Report: super::Diagnostics<Id<'d, ID>, X::Mode, Self::Evidence, TASK>;

    fn start<'turn, Route, S, O: credit::Origin, X, A, const METHOD: u8>(
        opening: &mut super::Opening<'_, '_, '_, '_, 'd, Self::Incoming<O>, O, X, N>,
        head: RequestHead<Route::Request>,
        start: admit::Start,
        cases: (
            impl FnOnce(credit::Loan<Request<'d, Route::Request>, O>) -> Self::Incoming<O>,
            impl FnOnce(Admitted<'d, Route::Request>) -> Self::Incoming<O>,
        ),
        permit: Option<Permit<'turn, 'd>>,
        app: &S,
        storage: A,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        Route: for<'v> manifold::Invoke<'d, S, &'v mut Value<'d, Route, S>, Infallible>,
        X: Plan<'d, Conn = Id<'d, ID>, Evidence = Self::Evidence>,
        X::Report: super::Diagnostics<Id<'d, ID>, X::Mode, Self::Evidence, TASK>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: response::Stored<'d, Id<'d, ID>>,
    {
        use crate::server::task::input::start::buffered;
        let key = opening.key();
        let book = &mut *opening.book;
        let carrier = &mut *opening.native;
        let turn = &mut *opening.turn;
        let row = match book.requests.try_vacant(key) {
            Ok(row) => row,
            Err(error) => {
                drop(head);
                return if TASK {
                    Err(Error::Incoming(error))
                } else {
                    Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm))
                };
            }
        };
        let control = buffered::<_, Route, _, _, _, _, N, TASK, false, METHOD>(
            row,
            (&book.body_credit, carrier, turn),
            head,
            start,
            cases,
            permit,
            (app, storage),
        );
        book.requests.account(control);
        Ok(ControlFlow::Continue(()))
    }

    fn respond<Route, S, O: credit::Origin, X, A, const METHOD: u8>(
        row: Vacant<'_, Self::Incoming<O>, N>,
        input: Admitted<'d, Route::Request>,
        carrier: &mut Connection<'d, X::Fields, Self::Evidence>,
        app: &S,
        storage: A,
        turn: &mut super::Turn<'_, '_, 'd, X>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        Route: for<'v> manifold::Invoke<'d, S, &'v mut Value<'d, Route, S>, Infallible>,
        X: Plan<'d, Conn = Id<'d, ID>, Evidence = Self::Evidence>,
        X::Report: super::Diagnostics<Id<'d, ID>, X::Mode, Self::Evidence, TASK>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: response::Stored<'d, Id<'d, ID>>,
    {
        use crate::server::task::input::finish::complete_buffered;
        complete_buffered::<_, Route, _, _, _, N, TASK, METHOD>(
            row, input.head, input.body, carrier, app, storage, turn,
        )
    }
}
