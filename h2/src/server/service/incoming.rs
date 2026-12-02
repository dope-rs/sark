use std::{
    convert::Infallible,
    mem::{ManuallyDrop, align_of, offset_of, size_of},
    ops::ControlFlow,
    ptr::NonNull,
};

use super::{Request, Route};
use crate::{
    conn::{self, event, machine},
    frame::numbers,
    server::{app, response, task},
    stream,
};
use o3::{
    buffer::{
        resident::{self, bound},
        segments,
        storage::Shared,
    },
    mem::slot,
};
use sark_core::{
    body::{
        self,
        credit::{
            self,
            raw::{Ledger, Loan},
        },
    },
    decode::{Decode, incoming::raw::Buffered},
    life::{self, mode::Disabled},
    manifold::{self, schedule, stream::Boundary},
    request::Head,
};
use sark_http::{
    field::metadata::{
        packed,
        section::{self, storage::Bytes},
    },
    payload::response::dispatch,
};

type Fields = Head<packed::Decoded<Bytes>>;
type BytesBody<'d> = segments::raw::Data<'d, Infallible, Infallible>;
type Open<'d> = body::Body<'d, body::Segmented, Infallible, Infallible>;
type Ready<'d> = body::Body<
    'd,
    body::Segmented,
    Infallible,
    Infallible,
    body::admit::Buffered,
    <body::Segmented as body::Buffer<'d>>::Parts,
>;
type Product<B> = Buffered<Phase, Fields, B, ()>;
type Connection<'d, F, E> = machine::Connection<
    'd,
    crate::ServerRole,
    F,
    Shared<resident::State<'d>>,
    section::rules::RejectPush,
    E,
>;

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum Phase {
    Open,
    Ready,
    Status,
    Head,
    Body,
}

#[repr(C)]
pub union Incoming<'d> {
    tag: Phase,
    open: ManuallyDrop<Product<Open<'d>>>,
    ready: ManuallyDrop<Product<Ready<'d>>>,
    status: ManuallyDrop<response::raw::Status<Phase>>,
    head: ManuallyDrop<response::raw::HeadLayout<'d, Phase>>,
    body: ManuallyDrop<response::raw::BodyLayout<'d, Phase, ()>>,
}

const _: () = {
    assert!(size_of::<Incoming<'static>>() >= size_of::<Product<Open<'static>>>());
    assert!(align_of::<Incoming<'static>>() >= align_of::<Product<Open<'static>>>());
    assert!(size_of::<Incoming<'static>>() >= size_of::<Product<Ready<'static>>>());
    assert!(align_of::<Incoming<'static>>() >= align_of::<Product<Ready<'static>>>());
    assert!(offset_of!(Product<Open<'static>>, body) == offset_of!(Product<Ready<'static>>, body));
};

impl<'d, H, B> task::RequestTypes<'d> for Route<H, B> {
    type Incoming = Incoming<'d>;
}

mod raw {
    use super::*;

    impl Drop for Incoming<'_> {
        fn drop(&mut self) {
            unsafe {
                match self.tag {
                    Phase::Open => ManuallyDrop::drop(&mut self.open),
                    Phase::Ready => ManuallyDrop::drop(&mut self.ready),
                    Phase::Status => ManuallyDrop::drop(&mut self.status),
                    Phase::Head => ManuallyDrop::drop(&mut self.head),
                    Phase::Body => ManuallyDrop::drop(&mut self.body),
                }
            }
        }
    }

    unsafe impl<'d> task::OutputLayout<'d> for Incoming<'d> {
        type HeadTag = Phase;
        type BodyTag = Phase;
        type BodyState = ();
        const HEAD: Phase = Phase::Head;
        const BODY: Phase = Phase::Body;
        fn state(_: &()) -> sark_core::manifold::task::response::State {
            sark_core::manifold::task::response::State::Complete(life::Outcome::Completed)
        }
    }

    impl<'d> task::Inputs<'d> for Incoming<'d> {
        fn reset<C: Copy, F, E, O, M, const LOCAL: bool, const CLOSED: bool>(
            mut input: Loan<slot::Occupied<'_, Self>, O>,
            ledger: &mut Ledger<'_, O>,
            connection: &mut Connection<'d, F, E>,
            owner: C,
            key: stream::Key,
            mode: &mut M,
            code: numbers::ErrorCode,
        ) -> Result<(), task::PayloadError>
        where
            F: section::rules::Policy,
            E: event::Evidence,
            O: credit::Origin,
            M: life::Mode<C, stream::Key>,
        {
            let pointer = input.as_mut_ptr();
            match unsafe { pointer.cast::<Phase>().as_ptr().read() } {
                Phase::Open => response::raw::credited::<_, _, _, _, _, _, LOCAL, CLOSED>(
                    unsafe { input.project(pointer.cast::<Product<Open<'d>>>()) },
                    ledger,
                    connection,
                    owner,
                    key,
                    mode,
                    code,
                ),
                Phase::Ready => {
                    response::raw::ready::<_, _, _, _, _, _, LOCAL, CLOSED>(
                        unsafe { input.project(pointer.cast::<Product<Ready<'d>>>()) },
                        connection,
                        owner,
                        key,
                        mode,
                        code,
                    );
                    Ok(())
                }
                Phase::Status => {
                    unsafe {
                        response::raw::empty::<_, _, _, _, _, _, LOCAL, CLOSED>(
                            input, connection, owner, key, mode, code,
                        )
                    };
                    Ok(())
                }
                Phase::Head => {
                    let head = pointer.cast::<response::raw::HeadLayout<'d, Phase>>();
                    let head = unsafe {
                        input.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
                            (*head.as_ptr()).head
                        )))
                    };
                    unsafe {
                        response::raw::output::<_, _, _, _, _, _, true, false, LOCAL, CLOSED>(
                            head, connection, owner, key, mode, code,
                        )
                    };
                    Ok(())
                }
                Phase::Body => {
                    let body = pointer.cast::<response::raw::BodyLayout<'d, Phase, ()>>();
                    let pending = unsafe {
                        input.project(NonNull::new_unchecked(core::ptr::addr_of_mut!(
                            (*body.as_ptr()).pending
                        )))
                    };
                    response::raw::pending::<_, _, _, _, _, LOCAL, CLOSED>(
                        pending, connection, owner, key, mode, code,
                    );
                    Ok(())
                }
            }
        }
    }

    impl<'d, H, B> task::SyncCases<'d> for Route<H, B>
    where
        H: manifold::Route<
                H,
                Request = Request<'static>,
                Kind = dispatch::Sync,
                Stream<'d> = dispatch::Never,
            >,
        for<'value> H: manifold::Invoke<'d, H, &'value mut Option<BytesBody<'d>>, Infallible>,
        B: bound::Bound + 'd,
    {
        fn begin<E, C: Copy, P>(
            &self,
            head: section::state::RetainedHead<
                <<Self as Decode<'d>>::Plan as section::Policy>::Block,
                section::state::Selected<<Self as Decode<'d>>::Plan>,
            >,
            requests: &mut task::Requests<'d, Self, 7>,
            connection: &mut Connection<'d, <Self as Decode<'d>>::Plan, E>,
            key: stream::Key,
            boundary: Boundary,
            owner: C,
            work: dope::core::driver::schedule::app::Work<'_, 'd>,
            limits: crate::server::Config,
            report: &mut P,
        ) -> Result<ControlFlow<numbers::ErrorCode>, conn::Error>
        where
            E: event::Evidence,
            P: app::Diagnostic<Infallible, C>,
        {
            let mode = &mut Disabled;
            let (head, length) = match self.try_head(head) {
                Ok(head) => head,
                Err(error) => {
                    unsafe {
                        requests.status_sync(connection, key, error.status(), Phase::Status, limits)
                    };
                    return Ok(ControlFlow::Continue(()));
                }
            };
            let (rows, credit) = unsafe { requests.parts() };
            unsafe {
                task::begin_buffered::<
                    Incoming<'d>,
                    Phase,
                    (),
                    Request<'static>,
                    body::Segmented,
                    H,
                    H,
                    _,
                    _,
                    C,
                    _,
                    _,
                    (),
                    7,
                    false,
                >(
                    rows,
                    credit,
                    key,
                    head.into(),
                    length,
                    usize::MAX,
                    boundary,
                    [Phase::Open, Phase::Ready],
                    work,
                    limits,
                    connection,
                    owner,
                    &self.handler,
                    (),
                    mode,
                    report,
                )
            }
        }

        fn data<O: credit::Origin, E, const DATA: usize>(
            &self,
            mut input: Loan<
                slot::Occupied<'_, schedule::Entry<'_, stream::Key, Self::Incoming, 7>>,
                O,
            >,
            ledger: &mut Ledger<'_, O>,
            connection: &mut Connection<'d, <Self as Decode<'d>>::Plan, E>,
            data: [event::DataPayload<'d>; DATA],
            boundary: Boundary,
            limits: crate::server::Config,
        ) -> schedule::ControlTurn<conn::DataBlock>
        where
            E: event::Evidence,
        {
            let owner = ();
            let mode = &mut Disabled;
            let pointer = unsafe { (*input.as_mut_ptr().as_ptr()).as_mut_ptr() };
            match unsafe { pointer.cast::<Phase>().as_ptr().read() } {
                Phase::Open => unsafe {
                    task::receive::<
                        Self::Incoming,
                        _,
                        _,
                        _,
                        (),
                        _,
                        body::Segmented,
                        Fields,
                        Phase,
                        (),
                        7,
                        false,
                        DATA,
                        1,
                    >(
                        connection,
                        owner,
                        limits,
                        input,
                        Phase::Ready,
                        [Phase::Ready],
                        data,
                        boundary,
                        ledger,
                        mode,
                    )
                },
                Phase::Ready => unsafe {
                    task::receive_ready::<Self::Incoming, Product<Ready<'d>>, _, _, _, DATA>(
                        input, data, connection,
                    )
                },
                Phase::Status | Phase::Head | Phase::Body => {
                    task::receive_output::<_, _, _, _, 7, DATA, false>(
                        input, data, boundary, owner, mode,
                    );
                }
            }
            schedule::ControlTurn::idle()
        }

        unsafe fn select<O: credit::Origin, E, C: Copy, P>(
            &self,
            mut input: Loan<
                slot::Occupied<'_, schedule::Entry<'_, stream::Key, Self::Incoming, 7>>,
                O,
            >,
            _: &mut Ledger<'_, O>,
            connection: &mut Connection<'d, <Self as Decode<'d>>::Plan, E>,
            owner: C,
            _: crate::server::Config,
            report: &mut P,
        ) -> schedule::ControlTurn<conn::DataBlock>
        where
            E: event::Evidence,
            P: app::Diagnostic<Infallible, C>,
        {
            let mode = &mut Disabled;
            let pointer = unsafe { (*input.as_mut_ptr().as_ptr()).as_mut_ptr() };
            match unsafe { pointer.cast::<Phase>().as_ptr().read() } {
                Phase::Ready => unsafe {
                    task::ready::<
                        Self::Incoming,
                        Phase,
                        (),
                        Request<'static>,
                        body::Segmented,
                        H,
                        H,
                        _,
                        _,
                        _,
                        C,
                        _,
                        _,
                        (),
                        7,
                        false,
                    >(input, connection, owner, &self.handler, (), mode, report)
                },
                Phase::Open => {
                    let mut metadata = ManuallyDrop::new(input.into_uninit());
                    let row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                    schedule::ControlTurn::idle().apply(row)
                }
                Phase::Status => {
                    let mut metadata = ManuallyDrop::new(input.into_uninit());
                    let mut row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                    let code = unsafe {
                        (*row
                            .as_mut_ptr()
                            .cast::<response::raw::Status<Phase>>()
                            .as_ptr())
                        .code
                    };
                    unsafe {
                        task::write_status::<_, _, _, _, _, _, 7, false>(
                            row, code, connection, owner, mode, report,
                        )
                    }
                }
                Phase::Head => {
                    let mut metadata = ManuallyDrop::new(input.into_uninit());
                    let row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                    unsafe {
                        task::write_head::<_, _, _, _, _, _, _, 7, false>(
                            task::Output::selected(row),
                            connection,
                            owner,
                            ControlFlow::<_, Infallible>::Break(life::Outcome::Completed),
                            mode,
                            report,
                        )
                    }
                }
                Phase::Body => {
                    let mut metadata = ManuallyDrop::new(input.into_uninit());
                    let row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                    unsafe {
                        task::write_body::<_, _, _, _, _, _, _, 7, false>(
                            task::Output::selected(row),
                            connection,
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
}
