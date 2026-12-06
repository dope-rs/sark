use crate::{
    conn::event,
    frame::numbers,
    server::{
        payload,
        response::{self, encode, guard},
        task::{self, Connection, identify, timers::Transitions},
    },
    stream,
};
use o3::{
    depot::{array::Index, queue::indexed::lanes::entry},
    mem::slot,
};
use sark_core::{
    body::{self, credit},
    deadline::timeline::Transition,
    life::{self, exchange},
    manifold::{schedule::Insert, task::response::State},
};
use sark_http::{field::metadata::section::rules, owner::cause, payload::response::dispatch};
use std::{convert::Infallible, ops::ControlFlow, ptr};

/// # Safety
/// The head and credited body have disjoint owners. The reply holds the final head borrow.
/// The caller transfers sole responsibility for dropping the head through its pointer.
/// The row's final output prefix is vacant and disjoint from the head and body.
pub(in crate::server) unsafe fn denied<
    'row,
    'value,
    'reply,
    'd: 'reply,
    I,
    H,
    B,
    R,
    O,
    F,
    E,
    Owner: Copy,
    M,
    P,
    const LIVE: bool,
>(
    mut row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    head: ptr::NonNull<H>,
    body: credit::raw::Loan<slot::Occupied<'value, B>, O>,
    reply: R,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F, E>,
    turn: &mut task::raw::Turn<'_, '_, 'd, Owner, M, P>,
) -> ControlFlow<numbers::ErrorCode>
where
    I: task::raw::Incoming<'d>,
    B: guard::raw::Guarded,
    R: dispatch::Emit<'reply, 'd, (), Infallible, Kind = dispatch::Sync, Stream = dispatch::Never>,
    O: credit::Origin,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: task::raw::Diagnostics<Owner, M, E, true>,
{
    use crate::server::task::response::raw::Output;
    use dispatch::Emit;
    const {
        assert!(size_of::<I>() >= size_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
        assert!(align_of::<I>() >= align_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
    }
    let owner = turn.owner;
    let mode = &mut *turn.mode;
    let report = &mut *turn.report;
    let key = row.key();
    let call = identify(owner, key);
    let produced = row
        .as_mut_ptr()
        .cast::<response::raw::HeadLayout<'d, I::HeadTag>>();
    let dest = unsafe { ptr::addr_of_mut!((*produced.as_ptr()).head).cast() };
    let mut output = response::Head::new(
        unsafe { slot::raw::Vacant::new(&mut *dest) },
        State::Complete(life::Outcome::Rejected),
        response::Count::Settled,
    );
    let encoder = unsafe {
        encode::raw::Encoder::<_, M, (), Owner, true>::new(
            (&mut *carrier, key),
            output.get_mut(),
            None,
            (),
        )
    };
    let done = <R as Emit<'reply, 'd, (), Infallible>>::consume(reply, encoder);
    unsafe { head.as_ptr().drop_in_place() };
    let code = 'failed: {
        let prepared = match done {
            Ok(Ok((prepared, _))) => prepared,
            Ok(Err((_, error))) | Err(error) => {
                drop(output);
                let code = error.code();
                drop(report.failure(mode, call, error));
                break 'failed code;
            }
        };
        let (mut writer, progress) = prepared.commit();
        let progress = match progress {
            Ok(progress) => progress,
            Err(error) => {
                drop(output);
                let _ = writer.clear();
                let code = error.code();
                drop(report.failure(mode, call, error));
                break 'failed code;
            }
        };
        if let Err(error) = B::release(body, ledger, mode, call) {
            drop(output);
            if progress.is_break() {
                let _ = writer.clear();
            }
            row.into_uninit();
            return ControlFlow::Break(payload::Error::Body(body::Error::Credit(error)).code());
        }
        if let Some(observer) = mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        output.into_uninit();
        let mut output = unsafe { Output::initialized(row) };
        match progress {
            ControlFlow::Break(_) => {
                let mut row = output.retain();
                row.move_to_back(Index::at::<4>());
            }
            ControlFlow::Continue(()) => {
                output.head().observe(mode, call);
                if output.head().pending.is_empty() {
                    let finished = writer.finish();
                    drop(output);
                    if let Err(error) = finished {
                        let code = error.code();
                        drop(report.failure(mode, call, error));
                        return ControlFlow::Break(code);
                    }
                    call.retire(mode, life::Outcome::Rejected);
                } else {
                    let body = output.into_body();
                    let mut row = body.retain();
                    row.move_to_back(Index::at::<1>());
                }
            }
        }
        return ControlFlow::Continue(());
    };
    let released = B::release(body, ledger, mode, call);
    row.into_uninit();
    ControlFlow::Break(match released {
        Ok(()) => code,
        Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
    })
}

pub(in crate::server) fn close<
    'd,
    C: Copy,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<C, stream::Key>,
    const TASK: bool,
>(
    carrier: &mut Connection<'d, F, E>,
    call: exchange::Id<C, stream::Key>,
    code: numbers::ErrorCode,
    mode: &mut M,
) {
    if TASK {
        if let Some(retired) = carrier.streams().retire(call.stream(), code) {
            retired.release(mode, call.connection(), cause::Staging::Reset);
        }
        call.retire(mode, life::Outcome::Rejected);
    } else {
        carrier.streams().cancel(call.stream(), code);
    }
}

pub(in crate::server) fn rejected(failure: Insert<stream::Key, ()>) -> numbers::ErrorCode {
    match failure {
        Insert::Full { .. } => numbers::ErrorCode::EnhanceYourCalm,
        Insert::Occupied { .. } | Insert::Excluded { .. } => numbers::ErrorCode::InternalError,
    }
}
