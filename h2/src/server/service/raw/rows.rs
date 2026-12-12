use crate::server::SelectedInput;
use crate::{
    conn::{self, event},
    frame::numbers,
    server::{
        lane::Plan,
        response,
        service::{self, BytesBody, Fields, Product, Ready, Request, Route},
        task::{self, works::Router},
    },
};
use dope::core::driver::route::Identity;
use dope::manifold::network::listener::conn::Id;
use o3::{
    alloc,
    buffer::resident::bound,
    depot::map::{self, keyed::exact::phase},
};
use sark_core::{
    body::{self, credit},
    life,
    manifold::{
        self,
        schedule::{self, LANES},
        stream::Boundary,
    },
};
use sark_http::payload::response::dispatch;
use std::{convert::Infallible, mem::ManuallyDrop, ops::ControlFlow};

unsafe impl<'d, ID, H, B> task::raw::Select<'d, ID, LANES, false> for Route<H, B>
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

    fn index(_: map::Plan) -> Result<Self::Index, alloc::Error> {
        Ok(())
    }

    fn data<O: credit::Origin, X, const DATA: usize>(
        _: &mut Router<'_, Self, (), ()>,
        current: SelectedInput<'_, '_, '_, '_, '_, '_, 'd, Self::Incoming, O, X, LANES>,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
    ) -> schedule::ControlTurn<conn::DataBlock>
    where
        X: Plan<'d, Conn = Id<'d, ID>, Evidence = Self::Evidence>,
        X::Report: task::raw::Diagnostics<Id<'d, ID>, X::Mode, Self::Evidence, false>,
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
                    X,
                    body::Segmented,
                    Fields,
                    LANES,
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
                <Self::Incoming as task::raw::Incoming<'d>>::output::<_, _, _, LANES, DATA, false>(
                    input, data, boundary, turn.owner, turn.mode,
                );
            }
        }
        schedule::ControlTurn::idle()
    }

    unsafe fn select<O: credit::Origin, X, const LANE: usize>(
        router: &mut Router<'_, Self, (), ()>,
        current: SelectedInput<'_, '_, '_, '_, '_, '_, 'd, Self::Incoming, O, X, LANES>,
    ) -> schedule::ControlTurn<conn::DataBlock>
    where
        X: Plan<'d, Conn = Id<'d, ID>, Evidence = Self::Evidence>,
        X::Report: task::raw::Diagnostics<Id<'d, ID>, X::Mode, Self::Evidence, false>,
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
                <Self as task::raw::Select<'d, ID, LANES, false>>::respond::<
                    H,
                    H,
                    _,
                    X,
                    (),
                    { u8::MAX },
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
                        LANES,
                        false,
                    >(
                        row,
                        code,
                        (turn.clock, turn.now.into()),
                        conn.egress(),
                        turn.owner,
                        turn.mode,
                        turn.report,
                    )
                }
            }
            service::raw::Phase::Head => {
                let mut metadata = ManuallyDrop::new(input.into_uninit());
                let row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                unsafe {
                    Output::<service::raw::Incoming<'d>, LANES, phase::Occupied, true, true>::selected(row)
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
                    Output::<service::raw::Incoming<'d>, LANES, phase::Occupied, false, true>::selected(row)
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
