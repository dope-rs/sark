use std::{convert::Infallible, mem, ptr};

use dope::core::BranchError;
use o3::{buffer::segments::Source, mem::slot};
use sark_core::{
    body::{self, Receiving, Segmented, admit, credit::{self, Loan, raw::Ledger}},
    decode::Decode,
    life,
    manifold::{schedule, stream::{Boundary, Payload as _}, task::response::State},
    request::Head,
};
use sark_http::field::metadata::{packed, section::storage::Bytes};

use crate::{
    conn::{self, event},
    frame::numbers::ErrorCode,
    server::{app, payload, response::{self, Count, Encoder}, sync::{self, Dispatch, Input, InputSlot, InputVacant, Phase}},
    stream,
};

use super::{Handler, Route};

type Fields = Head<packed::Decoded<Bytes>>;
const OPEN: u8 = 0;
const READY: u8 = 1;

#[doc(hidden)]
#[repr(u8)]
pub enum Incoming<'d> {
    Open { head: Fields, body: Receiving<'d, Segmented> } = OPEN,
    Ready { head: Fields, body: Source<'d> } = READY,
}

mod raw {
    use super::*;

    impl<'d> sark_core::decode::incoming::Incoming for Incoming<'d> {
        fn release<O: credit::Origin>(
            mut input: Loan<slot::Occupied<'_, Self>, O>,
        ) -> Option<credit::Release<O>> {
            let mut selected = input.as_mut_ptr();
            match unsafe { selected.as_mut() } {
                Self::Open { head, body } => {
                    let body = ptr::NonNull::from(body);
                    // The exact incoming owner transfers head and receiver destruction once.
                    unsafe { ptr::drop_in_place(head) };
                    Some(Receiving::release(unsafe { input.project(body) }))
                }
                Self::Ready { .. } => {
                    drop(input);
                    None
                }
            }
        }
    }

    impl<'d, H: Handler> Dispatch<'d> for Route<H> {
        type Incoming = Incoming<'d>;

        fn begin<O: credit::Origin, C: Copy, P: app::Diagnostic<Infallible, C>>(
            &self,
            (head, plan): <Self as Decode<'d>>::Head,
            mut input: Loan<slot::Occupied<'_, Option<InputVacant<'_, 'd, Self>>>, O>,
            _: &mut Ledger<'_, O>,
            native: &mut Input<'_, 'd, Self, O>,
            key: stream::Key,
            boundary: Boundary,
            _: C,
            _: &mut P,
        ) {
            let start = match plan.try_start(native.limits().max_request_body_bytes, boundary) {
                Ok(start) => start,
                Err(error) => {
                    drop(input);
                    drop(head);
                    native.reset(key, payload::Error::Body(error).code());
                    return;
                }
            };
            let vacant = unsafe { input.as_mut_ptr().as_mut().take() };
            drop(input.into_uninit());
            let Some(vacant) = vacant else {
                drop(head);
                native.reset(key, ErrorCode::EnhanceYourCalm);
                return;
            };
            let mut vacant = vacant.into_inner();
            let root = vacant.as_mut_ptr();
            let selected = unsafe { sync::book::raw::input_ptr(root) };
            unsafe { root.as_ptr().cast::<u8>().write(sync::INPUT) };
            match start {
                admit::Start::Open(track) => {
                    let selected = selected.cast::<ReceivingLayout<'d>>();
                    let body = unsafe {
                        slot::Vacant::new(&mut *ptr::addr_of_mut!((*selected.as_ptr()).body).cast())
                    };
                    let body = match Receiving::<'d, Segmented>::start(body, (), (), track) {
                        Ok(body) => body,
                        Err(never) => match never {},
                    };
                    drop(body.into_uninit());
                    unsafe {
                        ptr::addr_of_mut!((*selected.as_ptr()).head).write(head.into());
                        ptr::addr_of_mut!((*selected.as_ptr()).tag).write(OPEN);
                    }
                    drop(unsafe { vacant.assume_init() });
                }
                admit::Start::Finished(_) => {
                    let selected = selected.cast::<ReadyLayout<'d>>();
                    unsafe {
                        ptr::addr_of_mut!((*selected.as_ptr()).head).write(head.into());
                        ptr::addr_of_mut!((*selected.as_ptr()).body).write(Source::EMPTY);
                        ptr::addr_of_mut!((*selected.as_ptr()).tag).write(READY);
                    }
                    let entry = unsafe { vacant.assume_init() };
                    ready_turn(native.blocked()).apply(entry);
                }
            }
        }

        fn push<O: credit::Origin, C: Copy, P: app::Diagnostic<Infallible, C>>(
            &self,
            mut input: Loan<slot::Occupied<'_, InputSlot<'_, 'd, Self>>, O>,
            ledger: &mut Ledger<'_, O>,
            native: &mut Input<'_, 'd, Self, O>,
            data: event::DataPayload<'d>,
            boundary: Boundary,
            _: C,
            _: &mut P,
        ) {
            let mut root = input.as_mut_ptr();
            let entry = unsafe { root.as_mut() };
            let key = entry.key();
            let code = match entry.get_mut() {
                Phase::Input(incoming @ Incoming::Open { .. }) => {
                    let selected = ptr::NonNull::from(incoming);
                    let layout = selected.cast::<ReceivingLayout<'d>>();
                    let pointer = unsafe { ptr::NonNull::from(&mut (*layout.as_ptr()).body) };
                    let max = unsafe { pointer.as_ref() }.max_body();
                    let mut body = unsafe { input.reborrow().project(pointer) };
                    let limits = native.limits();
                    let (source, permit) = data.into_parts();
                    let result = Receiving::join(
                        &mut body, ledger, &mut credit::Disabled::new(), source,
                        limits.request(max), limits.connection(),
                    );
                    match result {
                        Ok(()) => {
                            drop(permit);
                            if matches!(boundary, Boundary::End) {
                                unsafe { close(input, ledger, native, selected, key) };
                            } else {
                                drop(input.into_uninit());
                            }
                            return;
                        }
                        Err(body::PushError::Body(error)) => {
                            drop(permit);
                            payload::Error::Body(error).code()
                        }
                        Err(body::PushError::Codec(rejected)) => {
                            let (source, error) = rejected.into_parts();
                            drop(source);
                            drop(permit);
                            payload::Error::Segments(error).code()
                        }
                    }
                }
                Phase::Input(Incoming::Ready { .. }) => {
                    data.discard();
                    drop(input.into_uninit());
                    return;
                }
                Phase::Status(_) | Phase::Head(_) | Phase::Body(_) => {
                    data.discard();
                    drop(input.into_uninit());
                    return;
                }
            };
            let code = match native.discard(input, ledger) {
                Ok(()) => code,
                Err(error) => error.code(),
            };
            native.reset(key, code);
        }

        fn finish<O: credit::Origin, C: Copy, P: app::Diagnostic<Infallible, C>>(
            &self,
            mut input: Loan<slot::Occupied<'_, InputSlot<'_, 'd, Self>>, O>,
            ledger: &mut Ledger<'_, O>,
            native: &mut Input<'_, 'd, Self, O>,
            _: C,
            _: &mut P,
        ) {
            let mut root = input.as_mut_ptr();
            let entry = unsafe { root.as_mut() };
            let key = entry.key();
            let selected = match entry.get_mut() {
                Phase::Input(incoming @ Incoming::Open { .. }) => {
                    ptr::NonNull::from(incoming)
                }
                Phase::Input(Incoming::Ready { .. }) | Phase::Status(_) | Phase::Head(_) | Phase::Body(_) => {
                    drop(input.into_uninit());
                    return;
                }
            };
            unsafe { close(input, ledger, native, selected, key) };
        }

        fn respond<O: credit::Origin, C: Copy, P: app::Diagnostic<Infallible, C>>(
            &self,
            mut input: Loan<slot::Occupied<'_, InputSlot<'_, 'd, Self>>, O>,
            _: &mut Ledger<'_, O>,
            native: &mut Input<'_, 'd, Self, O>,
            owner: C,
            report: &mut P,
        ) -> schedule::ControlTurn<conn::DataBlock> {
            let mut entry = unsafe { input.as_mut_ptr().as_ptr().read() };
            drop(input.into_uninit());
            let key = entry.key();
            let selected = match entry.get_mut() {
                Phase::Input(incoming @ Incoming::Ready { .. }) => ptr::NonNull::from(incoming),
                Phase::Input(Incoming::Open { .. }) => return schedule::ControlTurn::idle().apply(entry),
                Phase::Status(_) | Phase::Head(_) | Phase::Body(_) => return schedule::ControlTurn::idle(),
            };
            if native.blocked() || !native.headers_ready() {
                return schedule::ControlTurn::blocked(conn::DataBlock::Egress).apply(entry);
            }
            let selected = selected.cast::<ReadyLayout<'d>>();
            let (head, body) = unsafe {
                (ptr::addr_of!((*selected.as_ptr()).head).read(),
                 ptr::addr_of!((*selected.as_ptr()).body).read())
            };
            let mut vacant = entry.into_uninit();
            let root = vacant.as_mut_ptr();
            let error = {
                let target = unsafe { response::raw::destination(&mut vacant) };
                let writer = Encoder::<_, _, life::mode::Disabled, _, _>::new(
                    native.connection(), key, target,
                    State::Complete(life::Outcome::Completed), Count::Pending, (), (),
                );
                let dispatched = writer.dispatch::<Self, H>(head, body, &self.handler);
                match dispatched {
                    Ok((staged, head)) => match staged.connection.streams().headers().try_commit(key) {
                        Ok(progress) => {
                            drop(head.into_uninit());
                            unsafe { root.as_ptr().cast::<u8>().write(sync::HEAD) };
                            let entry = unsafe { vacant.assume_init() };
                            let turn = unsafe {
                                sync::committed(staged.connection, entry, progress, owner, report)
                            };
                            mem::forget(staged);
                            return turn;
                        }
                        Err(error) => {
                            drop(head);
                            drop(staged);
                            BranchError::First(error)
                        }
                    },
                    Err((error, _)) => error,
                }
            };
            drop(vacant);
            sync::removed::<Self, _, _>(native.connection(), key, error, owner, report)
        }
    }

    // The selected pointer is the Open variant of this exact resident input.
    unsafe fn close<'d, H: Handler, O: credit::Origin>(
        mut input: Loan<slot::Occupied<'_, InputSlot<'_, 'd, Route<H>>>, O>,
        ledger: &mut Ledger<'_, O>,
        native: &mut Input<'_, 'd, Route<H>, O>,
        selected: ptr::NonNull<Incoming<'d>>,
        key: stream::Key,
    ) {
        let layout = selected.cast::<ReceivingLayout<'d>>();
        let body = unsafe { ptr::NonNull::from(&mut (*layout.as_ptr()).body) };
        let vacant = unsafe { input.as_mut_ptr().as_ptr().read() }.into_uninit();
        let body = unsafe { input.project(body) };
        let output = unsafe { ptr::addr_of_mut!((*layout.as_ptr()).body).cast() };
        match unsafe { Receiving::<'d, Segmented>::into_body_at(body, output) } {
            Ok(body) => {
                let body = body::Body::admit(body, ledger, &mut credit::Disabled::new())
                    .into_source();
                let selected = selected.cast::<ReadyLayout<'d>>();
                unsafe {
                    ptr::addr_of_mut!((*selected.as_ptr()).body).write(body);
                    ptr::addr_of_mut!((*selected.as_ptr()).tag).write(READY);
                }
                ready_turn(native.blocked()).apply(unsafe { vacant.assume_init() });
            }
            Err(rejected) => {
                let (body, error) = rejected.into_parts();
                unsafe { ptr::addr_of_mut!((*layout.as_ptr()).head).drop_in_place() };
                let release = Receiving::release(body);
                let code = match payload::discard(release, ledger, credit::Disabled::new()) {
                    Ok(()) => payload::Error::Body(error).code(),
                    Err(error) => error.code(),
                };
                drop(vacant);
                native.reset(key, code);
            }
        }
    }

    #[repr(C)]
    struct Layout<B> {
        tag: u8,
        head: Fields,
        body: B,
    }

    type ReceivingLayout<'d> = Layout<body::Receiving<'d, Segmented>>;
    type ReadyLayout<'d> = Layout<Source<'d>>;

    fn ready_turn(blocked: bool) -> schedule::ControlTurn<conn::DataBlock> {
        match blocked {
            true => schedule::ControlTurn::blocked(conn::DataBlock::Egress),
            false => schedule::ControlTurn::progress(schedule::WorkClass::Control),
        }
    }

    const _: () = {
        assert!(mem::size_of::<Incoming<'static>>() >= mem::size_of::<ReceivingLayout<'static>>());
        assert!(mem::size_of::<Incoming<'static>>() >= mem::size_of::<ReadyLayout<'static>>());
        assert!(mem::align_of::<Incoming<'static>>() == mem::align_of::<ReceivingLayout<'static>>());
        assert!(mem::align_of::<Incoming<'static>>() == mem::align_of::<ReadyLayout<'static>>());
        assert!(mem::offset_of!(ReceivingLayout<'static>, head) == mem::offset_of!(ReadyLayout<'static>, head));
        assert!(mem::offset_of!(ReceivingLayout<'static>, body) == mem::offset_of!(ReadyLayout<'static>, body));
        assert!(mem::size_of::<body::Receiving<'static, Segmented>>() >=
            mem::size_of::<body::Body<'static, Segmented, credit::Amount>>());
        assert!(mem::align_of::<body::Receiving<'static, Segmented>>() ==
            mem::align_of::<body::Body<'static, Segmented, credit::Amount>>());
    };
}

