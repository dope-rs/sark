use crate::server::SelectedInput;
use crate::{
    conn::{Error, event},
    frame::numbers,
    server::{
        RequestHead, Selected,
        lane::Plan,
        task::{self, Admitted, Connection, Value, response, works::Router},
    },
};
use dope::core::driver::{route::Identity, schedule::app::Permit};
use dope::manifold::network::listener::conn::Id;
use o3::{
    alloc,
    depot::map::{self, keyed::exact::phase},
    mem::slot,
};
use sark_core::{
    body::{admit, credit},
    manifold::{self, schedule::ControlTurn, stream::Boundary, task::response::StreamSlot},
};
use std::{convert::Infallible, mem, ops::ControlFlow, ptr};

/// # Safety
/// Each operation consumes only its original selected row and matching credit loan.
pub unsafe trait Select<'d, ID: Identity + 'd, const N: usize, const TASK: bool = true>:
    Sized
{
    type Incoming: task::raw::Incoming<'d>;
    type Evidence: event::Evidence;
    type Registry;
    type Index;

    fn index(cap: map::Plan) -> Result<Self::Index, alloc::Error>;

    fn data<O: credit::Origin, X, const DATA: usize>(
        router: &mut Router<'_, Self, Self::Registry, Self::Index>,
        input: SelectedInput<'_, '_, '_, '_, '_, '_, 'd, Self::Incoming, O, X, N>,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        X: Plan<'d, Conn = Id<'d, ID>, Evidence = Self::Evidence>,
        X::Report: task::raw::Diagnostics<Id<'d, ID>, X::Mode, Self::Evidence, TASK>;

    /// # Safety
    /// The selected row must be initialized in LANE with its original credit ledger.
    unsafe fn select<O: credit::Origin, X, const LANE: usize>(
        router: &mut Router<'_, Self, Self::Registry, Self::Index>,
        input: SelectedInput<'_, '_, '_, '_, '_, '_, 'd, Self::Incoming, O, X, N>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        X: Plan<'d, Conn = Id<'d, ID>, Evidence = Self::Evidence>,
        X::Report: task::raw::Diagnostics<Id<'d, ID>, X::Mode, Self::Evidence, TASK>;

    /// # Safety
    /// The row layouts and tags belong to this routed input and its credit account.
    /// A specified METHOD belongs to the same admitted stream.
    unsafe fn start<'turn, Route, S, X, A, const METHOD: u8>(
        opening: &mut super::Opening<'_, '_, '_, 'd, Self::Incoming, X, N>,
        head: RequestHead<Route::Request>,
        start: admit::Start,
        tags: [<Self::Incoming as task::raw::Incoming<'d>>::Tag; 2],
        permit: Option<Permit<'turn, 'd>>,
        app: &S,
        storage: A,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        Route: for<'v> manifold::Invoke<'d, S, &'v mut Value<'d, Route, S>, Infallible>,
        X: Plan<'d, Conn = Id<'d, ID>, Evidence = Self::Evidence>,
        X::Report: task::raw::Diagnostics<Id<'d, ID>, X::Mode, Self::Evidence, TASK>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: response::raw::Stored<'d, Id<'d, ID>>,
    {
        use crate::server::task::input::start::raw::buffered;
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
        let control = book.body_credit.scope(|mut ledger| unsafe {
            buffered::<_, Route, _, _, _, _, N, TASK, false, METHOD>(
                task::raw::Input {
                    row,
                    ledger: &mut ledger,
                    native: carrier,
                    turn,
                },
                head,
                start,
                tags,
                permit,
                app,
                storage,
            )
        });
        book.requests.account(control);
        Ok(ControlFlow::Continue(()))
    }

    /// # Safety
    /// The selected input owns the admitted response destination and typed request fields.
    /// A specified METHOD belongs to the same admitted stream.
    unsafe fn respond<Route, S, O, X, A, const METHOD: u8>(
        input: Selected<'_, '_, Self::Incoming, O, N>,
        carrier: &mut Connection<'d, X::Fields, Self::Evidence>,
        app: &S,
        storage: A,
        turn: &mut task::raw::Turn<'_, '_, 'd, X>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        O: credit::Origin,
        Route: for<'v> manifold::Invoke<'d, S, &'v mut Value<'d, Route, S>, Infallible>,
        X: Plan<'d, Conn = Id<'d, ID>, Evidence = Self::Evidence>,
        X::Report: task::raw::Diagnostics<Id<'d, ID>, X::Mode, Self::Evidence, TASK>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: response::raw::Stored<'d, Id<'d, ID>>,
    {
        use crate::server::task::input::finish::raw::complete_buffered;
        let mut backing = mem::ManuallyDrop::new(input.into_uninit());
        let mut row = unsafe { backing.as_mut_ptr().as_mut().assume_init_read() };
        if !carrier.protocol().is_idle() {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        }
        let pointer = row
            .as_mut_ptr()
            .cast::<Admitted<'d, Self::Incoming, Route::Request>>();
        let body =
            unsafe { slot::raw::Adopt::occupied(ptr::addr_of_mut!((*pointer.as_ptr()).body)) };
        let head =
            unsafe { slot::raw::Adopt::occupied(ptr::addr_of_mut!((*pointer.as_ptr()).head)) };
        unsafe {
            complete_buffered::<_, Route, _, _, _, N, phase::Occupied, TASK, METHOD>(
                row, head, body, carrier, app, storage, turn,
            )
        }
    }
}
