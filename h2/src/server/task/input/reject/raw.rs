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
use std::{convert::Infallible, mem, ops::ControlFlow, ptr};

/// # Safety
/// The original row owns disjoint head/body fields; head is the sole ManuallyDrop owner and reply its last borrow.
/// LOCAL is true only for Sync with an overlapping live body; other callers own the final prefix.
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
    const N: usize,
    const LIVE: bool,
    const TASK: bool,
    const LOCAL: bool,
>(
    mut row: entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
    head: ptr::NonNull<H>,
    body: credit::raw::Loan<slot::Occupied<'value, B>, O>,
    reply: R,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F, E>,
    owner: Owner,
    mode: &mut M,
    report: &mut P,
) -> ControlFlow<numbers::ErrorCode>
where
    I: task::raw::Incoming<'d>,
    B: guard::raw::Guarded,
    R: dispatch::Response<
            'reply,
            'd,
            (),
            Infallible,
            Kind = dispatch::Sync,
            Stream = dispatch::Never,
        >,
    O: credit::Origin,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: task::raw::Diagnostics<Owner, M, E, TASK>,
{
    use crate::server::task::response::raw::Output;
    use dispatch::Response;
    const {
        assert!(size_of::<I>() >= size_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
        assert!(align_of::<I>() >= align_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
    }
    let key = row.key();
    let call = identify(owner, key);
    let produced = row
        .as_mut_ptr()
        .cast::<response::raw::HeadLayout<'d, I::HeadTag>>();
    let mut temp = mem::MaybeUninit::uninit();
    let dest: *mut mem::MaybeUninit<response::Head<'d>> = if LOCAL {
        &mut temp
    } else {
        unsafe { ptr::addr_of_mut!((*produced.as_ptr()).head).cast() }
    };
    let mut output = response::Head::new(
        unsafe { slot::raw::Vacant::new(&mut *dest) },
        State::Complete(life::Outcome::Rejected),
        if TASK {
            response::Count::Settled
        } else {
            response::Count::Pending
        },
    );
    let encoder = unsafe {
        encode::raw::Encoder::<_, M, (), Owner, true>::new(
            (&mut *carrier, key),
            output.get_mut(),
            None,
            (),
        )
    };
    let done = <R as Response<'reply, 'd, (), Infallible>>::consume(reply, encoder);
    unsafe { head.as_ptr().drop_in_place() };
    let code = 'failed: {
        let prepared = match done {
            Ok(done) => done,
            Err(error) => {
                drop(output);
                let code = error.code();
                drop(report.failure(mode, call, error));
                break 'failed code;
            }
        };
        let prepared = match prepared {
            Ok((prepared, _)) => prepared,
            Err((writer, error)) => {
                drop(output);
                drop(writer);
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
                drop(writer);
                let code = error.code();
                drop(report.failure(mode, call, error));
                break 'failed code;
            }
        };
        if let Err(error) = B::release(body, ledger, mode, call) {
            drop(output);
            if let ControlFlow::Break(_) = progress {
                let _ = writer.clear();
            }
            drop(writer);
            drop(row.into_uninit());
            return ControlFlow::Break(payload::Error::Body(body::Error::Credit(error)).code());
        }
        if TASK {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::ResponseReady);
            }
        }
        if LOCAL {
            let value = output.into_inner();
            unsafe { ptr::addr_of_mut!((*produced.as_ptr()).head).write(value) };
        } else {
            drop(output.into_uninit());
        }
        let mut output = unsafe { Output::initialized(row) };
        match progress {
            ControlFlow::Break(_) => {
                drop(writer);
                let mut row = output.retain();
                row.move_to_back(Index::at::<4>());
            }
            ControlFlow::Continue(()) => {
                if TASK {
                    output.head().observe(mode, call);
                }
                if output.head().pending.is_empty() {
                    let finished = writer.finish();
                    drop(output);
                    if let Err(error) = finished {
                        let code = error.code();
                        drop(report.failure(mode, call, error));
                        return ControlFlow::Break(code);
                    }
                    if TASK {
                        call.retire(mode, life::Outcome::Rejected);
                    }
                } else {
                    let body = output.into_body();
                    drop(writer);
                    let mut row = body.retain();
                    row.move_to_back(Index::at::<1>());
                }
            }
        }
        return ControlFlow::Continue(());
    };
    let released = B::release(body, ledger, mode, call);
    drop(row.into_uninit());
    ControlFlow::Break(match released {
        Ok(()) => code,
        Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
    })
}

/// # Safety
/// head points to the sole ManuallyDrop owner borrowed by reply.
/// This unretained Sync path has no allocated row or credited body.
pub(in crate::server) unsafe fn denied_unretained<
    'reply,
    'd: 'reply,
    H,
    R,
    F,
    E,
    Owner: Copy,
    M,
    P,
    const TASK: bool,
>(
    head: ptr::NonNull<H>,
    reply: R,
    carrier: &mut Connection<'d, F, E>,
    key: stream::Key,
    owner: Owner,
    mode: &mut M,
    report: &mut P,
) -> ControlFlow<numbers::ErrorCode>
where
    R: dispatch::Response<
            'reply,
            'd,
            (),
            Infallible,
            Kind = dispatch::Sync,
            Stream = dispatch::Never,
        >,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: task::raw::Diagnostics<Owner, M, E, TASK>,
{
    let call = identify(owner, key);
    let mut temp = mem::MaybeUninit::uninit();
    let mut output = response::Head::new(
        slot::raw::Vacant::new(&mut temp),
        State::Complete(life::Outcome::Rejected),
        response::Count::Pending,
    );
    let encoder = unsafe {
        encode::raw::Encoder::<_, M, (), Owner, true>::new(
            (&mut *carrier, key),
            output.get_mut(),
            None,
            (),
        )
    };
    let done = <R as dispatch::Response<'reply, 'd, (), Infallible>>::consume(reply, encoder);
    unsafe { head.as_ptr().drop_in_place() };
    let prepared = match done {
        Ok(done) => done,
        Err(error) => {
            drop(output);
            let code = error.code();
            drop(report.failure(mode, call, error));
            return ControlFlow::Break(code);
        }
    };
    let prepared = match prepared {
        Ok((prepared, _)) => prepared,
        Err((writer, error)) => {
            drop(output);
            drop(writer);
            let code = error.code();
            drop(report.failure(mode, call, error));
            return ControlFlow::Break(code);
        }
    };
    let (mut writer, progress) = prepared.commit();
    match progress {
        Err(error) => {
            drop(output);
            let _ = writer.clear();
            drop(writer);
            let code = error.code();
            drop(report.failure(mode, call, error));
            return ControlFlow::Break(code);
        }
        Ok(ControlFlow::Break(_)) => {
            let _ = writer.clear();
            drop(writer);
            drop(output);
        }
        Ok(ControlFlow::Continue(())) => {
            if output.pending.is_empty() {
                let finished = writer.finish();
                drop(output);
                return match finished {
                    Ok(()) => ControlFlow::Continue(()),
                    Err(error) => {
                        let code = error.code();
                        drop(report.failure(mode, call, error));
                        ControlFlow::Break(code)
                    }
                };
            }
            drop(response::Head::take(output));
            drop(writer);
        }
    }
    ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm)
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
