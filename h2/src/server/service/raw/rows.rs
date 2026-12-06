use crate::server::SelectedInput;
use crate::{
    conn::{self, event},
    frame::numbers,
    server::{
        response,
        service::{self, BytesBody, Fields, Product, Ready, Request, Route},
        task::{self, timers, works::Router},
    },
    stream,
};
use dope::core::driver::route::Identity;
use dope::manifold::network::listener::conn::Id;
use o3::{alloc, buffer::resident::bound, depot::capacity};
use sark_core::{
    body::{self, credit},
    life,
    manifold::{self, schedule, stream::Boundary},
};
use sark_http::{field::metadata::section::rules, payload::response::dispatch};
use std::{convert::Infallible, mem::ManuallyDrop, ops::ControlFlow};

unsafe impl<'d, ID, H, B> task::raw::Select<'d, ID, 7, false> for Route<H, B>
where
    ID: Identity + 'd,
    H: manifold::Route<H, Request = Request, Kind = dispatch::Sync, Stream<'d> = dispatch::Never>,
    for<'value> H: manifold::Invoke<'d, H, &'value mut Option<BytesBody<'d>>, Infallible>,
    B: bound::Bound + 'd,
{
    type Incoming = service::raw::Incoming<'d>;
    type Evidence = event::Ignore;
    type Registry = ();
    type Index = ();

    fn index(_: capacity::Count) -> Result<Self::Index, alloc::Error> {
        Ok(())
    }

    fn data<O: credit::Origin, F, M, P, const DATA: usize>(
        _: &mut Router<'_, Self, (), ()>,
        current: SelectedInput<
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
            7,
        >,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
    ) -> schedule::ControlTurn<conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: timers::Transitions>,
        P: task::raw::Diagnostics<Id<'d, ID>, M, Self::Evidence, false>,
    {
        const {
            assert!(DATA <= 1);
        }
        let task::raw::Input {
            row: mut input,
            ledger,
            native: conn,
            turn,
        } = current;
        let metadata = input.as_mut_ptr();
        let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() };
        match unsafe { pointer.cast::<service::raw::Phase>().as_ptr().read() } {
            service::raw::Phase::Open => unsafe {
                <Self::Incoming as task::raw::Incoming<'d>>::receive::<
                    _,
                    _,
                    _,
                    Id<'d, ID>,
                    _,
                    body::Segmented,
                    Fields,
                    service::raw::Phase,
                    (),
                    7,
                    false,
                    DATA,
                    true,
                >(
                    conn,
                    input,
                    service::raw::Phase::Ready,
                    data,
                    boundary,
                    ledger,
                    turn,
                )
            },
            service::raw::Phase::Ready => {
                for data in data {
                    data.discard();
                }
                if DATA == 0 {
                    input.into_uninit();
                } else {
                    let key = input.key();
                    let value = unsafe { input.project(pointer.cast::<Product<Ready<'d>>>()) };
                    let row = unsafe { metadata.as_ptr().read() };
                    row.into_uninit();
                    drop(value);
                    conn.egress().cancel(key, numbers::ErrorCode::ProtocolError);
                }
            }
            service::raw::Phase::Status | service::raw::Phase::Head | service::raw::Phase::Body => {
                <Self::Incoming as task::raw::Incoming<'d>>::output::<_, _, _, 7, DATA, false>(
                    input, data, boundary, turn.owner, turn.mode,
                );
            }
        }
        schedule::ControlTurn::idle()
    }

    unsafe fn select<O: credit::Origin, F, M, P, const LANE: usize>(
        router: &mut Router<'_, Self, (), ()>,
        current: SelectedInput<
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
            7,
        >,
    ) -> schedule::ControlTurn<conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: timers::Transitions>,
        P: task::raw::Diagnostics<Id<'d, ID>, M, Self::Evidence, false>,
    {
        use crate::server::task::response::raw::Output;
        let task::raw::Input {
            row: mut input,
            native: conn,
            turn,
            ..
        } = current;
        let pointer = unsafe { (*input.as_mut_ptr().as_ptr()).as_mut_ptr() };
        match unsafe { pointer.cast::<service::raw::Phase>().as_ptr().read() } {
            service::raw::Phase::Ready => unsafe {
                <Self as task::raw::Select<'d, ID, 7, false>>::respond::<
                    service::raw::Phase,
                    (),
                    Request,
                    body::Segmented,
                    H,
                    H,
                    _,
                    _,
                    _,
                    _,
                    (),
                >(
                    input,
                    conn,
                    &router.core.as_ref().get_ref().handler,
                    (),
                    turn,
                )
            },
            service::raw::Phase::Open => {
                let mut metadata = ManuallyDrop::new(input.into_uninit());
                let row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                schedule::ControlTurn::idle().apply(row)
            }
            service::raw::Phase::Status => {
                let mut metadata = ManuallyDrop::new(input.into_uninit());
                let mut row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                let code = unsafe {
                    (*row
                        .as_mut_ptr()
                        .cast::<response::raw::Status<service::raw::Phase>>()
                        .as_ptr())
                    .code
                };
                unsafe {
                    response::raw::Status::<service::raw::Phase>::respond::<
                        service::raw::Incoming<'d>,
                        Self::Evidence,
                        _,
                        _,
                        _,
                        7,
                        false,
                    >(
                        row, code, conn.egress(), turn.owner, turn.mode, turn.report
                    )
                }
            }
            service::raw::Phase::Head => {
                let mut metadata = ManuallyDrop::new(input.into_uninit());
                let row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                unsafe {
                    Output::<service::raw::Incoming<'d>, 7, true, true, true>::selected(row)
                        .write::<Self::Evidence, _, _, _, _, false>(
                        conn.egress(),
                        turn.owner,
                        ControlFlow::<_, Infallible>::Break(life::Outcome::Completed),
                        turn.mode,
                        turn.report,
                    )
                }
            }
            service::raw::Phase::Body => {
                let mut metadata = ManuallyDrop::new(input.into_uninit());
                let row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                unsafe {
                    Output::<service::raw::Incoming<'d>, 7, true, false, true>::selected(row)
                        .write::<Self::Evidence, _, _, _, _, false>(
                        conn.egress(),
                        turn.owner,
                        ControlFlow::<_, Infallible>::Break(life::Outcome::Completed),
                        turn.mode,
                        turn.report,
                    )
                }
            }
        }
    }
}
