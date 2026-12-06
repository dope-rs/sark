use crate::{
    conn::{Error, event},
    frame::numbers,
    server::{
        RequestHead,
        task::{self, Connection, response, timers::Transitions},
    },
    stream,
};
use dope::core::driver::{route::Identity, schedule::app::Permit};
use dope::manifold::network::listener::conn::Id;
use o3::{alloc, depot::capacity, mem::slot};
use sark_core::{
    body::{admit, credit, flow},
    decode, life,
    manifold::{self, schedule::ControlTurn, stream::Boundary, task::response::StreamSlot},
    route,
};
use sark_http::field::metadata::section::rules;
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

    fn index(cap: capacity::Count) -> Result<Self::Index, alloc::Error>;

    fn data<O: credit::Origin, F, M, P, const DATA: usize>(
        router: &mut task::works::Router<'_, Self, Self::Registry, Self::Index>,
        input: super::Current<
            '_,
            '_,
            '_,
            '_,
            '_,
            '_,
            'd,
            Self::Incoming,
            O,
            F,
            Self::Evidence,
            Id<'d, ID>,
            M,
            P,
            N,
        >,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: task::raw::Diagnostics<Id<'d, ID>, M, Self::Evidence, TASK>;

    /// # Safety
    /// The selected row must be initialized in LANE with its original credit ledger.
    unsafe fn select<O: credit::Origin, F, M, P, const LANE: usize>(
        router: &mut task::works::Router<'_, Self, Self::Registry, Self::Index>,
        input: super::Current<
            '_,
            '_,
            '_,
            '_,
            '_,
            '_,
            'd,
            Self::Incoming,
            O,
            F,
            Self::Evidence,
            Id<'d, ID>,
            M,
            P,
            N,
        >,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: task::raw::Diagnostics<Id<'d, ID>, M, Self::Evidence, TASK>;

    /// # Safety
    /// The row layouts and tags belong to this routed input and its credit account.
    unsafe fn start<'turn, Tag: Copy, Prefix, Q, C, Route, S, F, M, P, A>(
        opening: &mut task::works::events::Opening<
            '_,
            '_,
            '_,
            'd,
            Self::Incoming,
            F,
            Self::Evidence,
            Id<'d, ID>,
            M,
            P,
            N,
        >,
        head: RequestHead<Q>,
        start: admit::Start,
        [open_tag, ready]: [Tag; 2],
        permit: Option<Permit<'turn, 'd>>,
        app: &S,
        storage: A,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        Q: route::Schema<Body = C>,
        C: flow::raw::Buffer<'d>,
        Route: manifold::Route<S, Request = Q>,
        for<'v> Route: manifold::Invoke<
                'd,
                S,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        F: rules::Policy,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: task::raw::Diagnostics<Id<'d, ID>, M, Self::Evidence, TASK>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: response::raw::Stored<'d, Id<'d, ID>>,
    {
        use crate::server::task::input::start::raw::buffered;
        let key = opening.key();
        let book = &mut *opening.book;
        let carrier = &mut *opening.native;
        let turn = &mut *opening.turn;
        book.body_credit.scope(|mut ledger| {
            let selected = book.requests.try_vacant(key);
            let row = match selected {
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
            let control = unsafe {
                buffered::<_, _, Prefix, Q, _, Route, _, _, _, _, _, _, _, _, N, TASK, false>(
                    task::raw::Input {
                        row,
                        ledger: &mut ledger,
                        native: carrier,
                        turn,
                    },
                    head,
                    start,
                    [open_tag, ready],
                    permit,
                    app,
                    storage,
                )
            };
            book.requests.account(control);
            Ok(ControlFlow::Continue(()))
        })
    }

    /// # Safety
    /// The selected input owns the admitted response destination and typed request fields.
    unsafe fn respond<Tag: Copy, Prefix, Q, C, Route, S, O, F, M, P, A>(
        input: super::Selected<'_, '_, Self::Incoming, O, N>,
        carrier: &mut Connection<'d, F, Self::Evidence>,
        app: &S,
        storage: A,
        turn: &mut task::raw::Turn<'_, '_, 'd, Id<'d, ID>, M, P>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        Q: route::Schema<Body = C>,
        C: flow::raw::Buffer<'d>,
        O: credit::Origin,
        Route: manifold::Route<S, Request = Q>,
        for<'v> Route: manifold::Invoke<
                'd,
                S,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        F: rules::Policy,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: task::raw::Diagnostics<Id<'d, ID>, M, Self::Evidence, TASK>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: response::raw::Stored<'d, Id<'d, ID>>,
    {
        use crate::server::task::input::finish::raw::complete_buffered;
        let mut backing = mem::ManuallyDrop::new(input.into_uninit());
        let mut row = unsafe { backing.as_mut_ptr().as_mut().assume_init_read() };
        if !carrier.streams().headers().is_ready() {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        }
        let pointer = row.as_mut_ptr().cast::<decode::raw::Buffered<
            Tag,
            RequestHead<Q>,
            flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered, C::Parts>,
            Prefix,
        >>();
        let body = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*pointer.as_ptr()).body).cast::<mem::MaybeUninit<
                    flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered, C::Parts>,
                >>(),
            )
            .assume_init()
        };
        let head = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*pointer.as_ptr()).head)
                    .cast::<mem::MaybeUninit<RequestHead<Q>>>(),
            )
            .assume_init()
        };
        unsafe {
            complete_buffered::<_, Q, _, Route, _, _, _, _, _, _, _, _, N, true, TASK>(
                row, head, body, carrier, app, storage, turn,
            )
        }
    }
}
