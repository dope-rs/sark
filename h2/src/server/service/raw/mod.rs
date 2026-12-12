use crate::{
    conn::event,
    frame::numbers,
    server::{
        payload, response,
        service::{Connection, Open, Product, Ready},
        task,
    },
    stream,
};
use o3::{depot::{map::keyed::exact::phase, queue::indexed::lanes::entry}, mem::slot};
use sark_core::{
    body::{self, credit},
    life::{self, exchange, mode},
    manifold::{schedule::LANES, task::response::State},
};
use sark_http::field::metadata::section::rules;
use std::{
    mem::{self, ManuallyDrop, align_of, offset_of, size_of},
    ptr::{self, NonNull},
};

mod rows;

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

unsafe impl<'d> task::raw::Incoming<'d> for Incoming<'d> {
    type Tag = Phase;
    type BufferedPrefix = ();
    type BodyState = ();
    const HEAD: Phase = Phase::Head;
    const STATUS: Phase = Phase::Status;
    const BODY: Phase = Phase::Body;
    fn state(_: &()) -> State {
        State::Complete(life::Outcome::Completed)
    }

    fn reset<C: Copy, F, E, O, M, const LOCAL: bool, const CLOSED: bool>(
        mut input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        conn: &mut Connection<'d, F, E>,
        owner: C,
        key: stream::Key,
        mode: &mut M,
        code: numbers::ErrorCode,
    ) -> Result<(), payload::Error>
    where
        F: rules::Policy,
        E: event::Evidence,
        O: credit::Origin,
        M: life::Mode<C, stream::Key>,
    {
        let pointer = input.as_mut_ptr();
        match unsafe { pointer.cast::<Phase>().as_ptr().read() } {
            Phase::Open => {
                let input = unsafe { input.project(pointer.cast::<Product<Open<'d>>>()) };
                if let Err(error) = input
                    .release()
                    .try_abandon(ledger, &mut mode.body(exchange::Id::new(owner, key)))
                {
                    return Err(payload::Error::Body(body::Error::Credit(error)));
                }
            }
            Phase::Ready => {
                drop(unsafe { input.project(pointer.cast::<Product<Ready<'d>>>()) });
            }
            Phase::Status => {
                response::raw::retire::<_, _, LOCAL, CLOSED>(conn.egress(), owner, key, mode, code);
                input.into_uninit();
                return Ok(());
            }
            Phase::Head => {
                let head = pointer.cast::<response::raw::HeadLayout<'d, Phase>>();
                let head = unsafe {
                    input.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                        (*head.as_ptr()).head
                    )))
                };
                unsafe {
                    Self::release::<_, _, _, _, true, false, LOCAL, CLOSED>(
                        conn.egress(),
                        head,
                        owner,
                        key,
                        mode,
                        code,
                    )
                };
                return Ok(());
            }
            Phase::Body => {
                let body = pointer.cast::<response::raw::BodyLayout<'d, Phase, ()>>();
                let pending = unsafe {
                    input.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                        (*body.as_ptr()).pending
                    )))
                };
                response::raw::Pending::release::<_, _, _, LOCAL, CLOSED>(
                    pending,
                    conn.egress(),
                    owner,
                    key,
                    mode,
                    code,
                );
                return Ok(());
            }
        }
        response::raw::retire::<_, _, LOCAL, CLOSED>(conn.egress(), owner, key, mode, code);
        Ok(())
    }
}

pub(super) unsafe fn close<'d, F: rules::Policy, E: event::Evidence>(
    selected: entry::raw::Slot<'_, stream::Key, Incoming<'d>, LANES, phase::Occupied>,
    account: &mut credit::raw::Account,
    conn: &mut Connection<'d, F, E>,
    pending: Option<numbers::ErrorCode>,
) {
    let key = selected.key();
    let mut selected = mem::ManuallyDrop::new(selected);
    let reset = account.scope(|mut ledger| {
        let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
        let mut metadata = input.as_mut_ptr();
        let entry = unsafe { metadata.as_mut() };
        let pointer = NonNull::from(entry.get_mut());
        let value = unsafe { input.project(pointer) };
        unsafe { metadata.as_ptr().read() }.into_uninit();
        <Incoming<'d> as task::raw::Incoming<'d>>::reset::<_, _, _, _, _, false, false>(
            value,
            &mut ledger,
            conn,
            (),
            key,
            &mut mode::Disabled(()),
            numbers::ErrorCode::NoError,
        )
    });
    let code = match reset {
        Ok(()) => pending,
        Err(error) => Some(error.code()),
    };
    if let Some(code) = code {
        conn.egress().cancel(key, code);
    }
}
