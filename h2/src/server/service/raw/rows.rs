use crate::{
    conn::{self, event},
    frame::numbers,
    server::{
        self, response,
        service::{self, BytesBody, Connection, Fields, Product, Ready, Request, Route},
        task::{self, timers},
    },
    stream,
};
use dope::core::driver::route::Identity;
use dope::manifold::network::listener::conn::Id;
use o3::{alloc,buffer::resident::bound,depot::capacity,mem::slot};
use sark_core::{
    body::{self, credit},
    life,
    manifold::{self, schedule, stream::Boundary},
};
use sark_http::{field::metadata::section::rules, payload::response::dispatch};
use std::{convert::Infallible, mem::ManuallyDrop, ops::ControlFlow, pin::Pin};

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

    fn index(_: capacity::Count) -> Result<Self::Index, alloc::Error> { Ok(()) }

    fn data<O: credit::Origin, F, M, P, const DATA: usize>(
        self: Pin<&mut Self>,
        mut input: credit::raw::Loan<
            slot::Occupied<'_, schedule::Entry<'_, stream::Key, Self::Incoming, 7>>,
            O,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        conn: &mut Connection<'d, F, Self::Evidence>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        _: &mut (),
        _: &mut (),
        limits: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, Id<'d, ID>, M, P>,
    ) -> schedule::ControlTurn<conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: timers::Transitions>,
        P: task::raw::Diagnostics<Id<'d, ID>, M, Self::Evidence, false>,
    {
        let owner = turn.owner;
        let mode = &mut *turn.mode;
        const {
            assert!(DATA <= 1);
        }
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
                    1,
                >(
                    conn,
                    owner,
                    limits,
                    input,
                    service::raw::Phase::Ready,
                    [service::raw::Phase::Ready],
                    data,
                    boundary,
                    ledger,
                    mode,
                )
            },
            service::raw::Phase::Ready => {
                for data in data {
                    data.discard();
                }
                if DATA == 0 {
                    drop(input.into_uninit());
                } else {
                    let key = input.key();
                    let value = unsafe { input.project(pointer.cast::<Product<Ready<'d>>>()) };
                    let row = unsafe { metadata.as_ptr().read() };
                    let vacant = row.into_uninit();
                    drop(value);
                    drop(vacant);
                    conn.streams()
                        .cancel(key, numbers::ErrorCode::ProtocolError);
                }
            }
            service::raw::Phase::Status | service::raw::Phase::Head | service::raw::Phase::Body => {
                <Self::Incoming as task::raw::Incoming<'d>>::output::<_, _, _, 7, DATA, false>(
                    input, data, boundary, owner, mode,
                );
            }
        }
        schedule::ControlTurn::idle()
    }

    unsafe fn select<O: credit::Origin, F, M, P, const LANE: usize>(
        self: Pin<&mut Self>,
        mut input: credit::raw::Loan<
            slot::Occupied<'_, schedule::Entry<'_, stream::Key, Self::Incoming, 7>>,
            O,
        >,
        _: &mut credit::raw::Ledger<'_, O>,
        conn: &mut Connection<'d, F, Self::Evidence>,
        _: &mut (),
        _: &mut (),
        _: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, Id<'d, ID>, M, P>,
    ) -> schedule::ControlTurn<conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: timers::Transitions>,
        P: task::raw::Diagnostics<Id<'d, ID>, M, Self::Evidence, false>,
    {
        let owner = turn.owner;
        let mode = &mut *turn.mode;
        use crate::server::task::response::raw::Output;
        let report = &mut *turn.report;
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
                    owner,
                    &self.as_ref().get_ref().handler,
                    (),
                    mode,
                    report,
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
                        _,
                        _,
                        _,
                        _,
                        _,
                        7,
                        false,
                    >(row, code, conn, owner, mode, report)
                }
            }
            service::raw::Phase::Head => {
                let mut metadata = ManuallyDrop::new(input.into_uninit());
                let row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                unsafe {
                    Output::<service::raw::Incoming<'d>, 7, true, true, true>::selected(
                        row,
                    )
                    .write::<_, _, _, _, _, _, false>(
                        conn,
                        owner,
                        ControlFlow::<_, Infallible>::Break(life::Outcome::Completed),
                        mode,
                        report,
                    )
                }
            }
            service::raw::Phase::Body => {
                let mut metadata = ManuallyDrop::new(input.into_uninit());
                let row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                unsafe {
                    Output::<service::raw::Incoming<'d>, 7, true, false, true>::selected(
                        row,
                    )
                    .write::<_, _, _, _, _, _, false>(
                        conn,
                        owner,
                        ControlFlow::<_, Infallible>::Break(life::Outcome::Completed),
                        mode,
                        report,
                    )
                }
            }
        }
    }
}
