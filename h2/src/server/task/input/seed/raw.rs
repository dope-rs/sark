use crate::{
    frame::numbers::{self, ErrorCode},
    server::{
        ParsedHead, Selected,
        lane::Plan,
        payload, response,
        task::{self, Connection, Product, identify, input::admit::fields},
    },
};
use dope::core::BranchError;
use sark_core::{
    body::{self, admit, credit, flow},
    life::Mode as _,
    request::Read,
    route,
};
use sark_http::request::Seq;
use std::{
    convert::Infallible,
    mem::{self, offset_of},
    ptr::{self, NonNull},
};

pub(in crate::server::task) unsafe fn request<
    'row,
    'value,
    'd,
    I,
    Q,
    O,
    X,
    const FINISHED: bool,
>(
    mut selected: Selected<'row, 'value, I, O, 9>,
    ids: &Seq<'d>,
    recv: I::Tag,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, X::Fields>,
    turn: &mut task::raw::Turn<'_, '_, 'd, X>,
) -> Result<Option<Selected<'row, 'value, I, O, 9>>, numbers::ErrorCode>
where
    I: task::raw::Incoming<'d>,
    Q: route::Own<'d, Infallible, Infallible>,
    Q::Head: Read<Q>,
    O: credit::Origin,
    X: Plan<'d>,
{
    const {
        assert!(size_of::<I>() >= size_of::<Product<'d, I, Q, admit::Open>>());
        assert!(align_of::<I>() >= align_of::<Product<'d, I, Q, admit::Open>>());
        assert!(size_of::<I>() >= size_of::<Product<'d, I, Q, admit::Finished>>());
        assert!(align_of::<I>() >= align_of::<Product<'d, I, Q, admit::Finished>>());
        assert!(
            offset_of!(Product<'d, I, Q, admit::Open>, head)
                == offset_of!(Product<'d, I, Q, admit::Finished>, head)
        );
        assert!(
            offset_of!(Product<'d, I, Q, admit::Open>, prefix)
                == offset_of!(Product<'d, I, Q, admit::Finished>, prefix)
        );
    }
    let owner = turn.owner;
    let mode = &mut *turn.mode;
    let base = unsafe { selected.as_mut_ptr().as_mut().as_mut_ptr() };
    let call = identify(owner, selected.key());
    let previous = base.cast::<task::Buffered<'d, I, ParsedHead<Q>, task::Buffer<'d, Q>>>();
    let head = unsafe { ptr::addr_of!((*previous.as_ptr()).head).read() };
    let head = <Q::Head as Read<Q>>::project(head);
    let rejected = 'request: {
        let Ok(id) = ids.try_next() else {
            drop(head);
            break 'request None;
        };
        let fields = match fields::<Q>(head, id) {
            Ok(fields) => fields,
            Err(code) => break 'request Some(code),
        };
        let seeded = {
            // SAFETY: Entry retains the full I allocation; no prefix or body loan survives.
            let loan = selected.reborrow();
            let mut input =
                unsafe { loan.project(base.cast::<mem::MaybeUninit<I>>()) }.into_vacant();
            if FINISHED {
                unsafe {
                    flow::raw::Receiver::<'d, Q::Codec, Infallible, Infallible, admit::Finished>::seed_at(
                        &mut input,
                        offset_of!(task::Buffered<'d, I, ParsedHead<Q>, task::Buffer<'d, Q>, admit::Buffered>, body),
                        offset_of!(Product<'d, I, Q, admit::Finished>, body),
                        id,
                    )
                }
            } else {
                unsafe {
                    flow::raw::Receiver::<'d, Q::Codec, Infallible, Infallible, admit::Open>::seed_at(
                        &mut input,
                        offset_of!(task::Buffered<'d, I, ParsedHead<Q>, task::Buffer<'d, Q>>, body),
                        offset_of!(Product<'d, I, Q, admit::Open>, body),
                        id,
                    )
                }
            }
        };
        if let Err((release, error)) = seeded {
            drop(fields);
            let freed = release.try_abandon(ledger, &mut mode.body(call));
            let mut backing = selected.into_uninit();
            let row = unsafe { backing.as_mut_ptr().as_mut().assume_init_read() }.into_uninit();
            return match error.into() {
                BranchError::First(error) => {
                    mode.diagnostic(&error);
                    let code = flow::raw::Failure::reject(&error).status();
                    drop(error);
                    freed
                        .map_err(|error| payload::Error::Body(body::Error::Credit(error)).code())?;
                    unsafe {
                        response::raw::Status::<I::Tag>::install::<I, X::Conn, _, 9, true>(
                            row,
                            code,
                            carrier.protocol().queued() >= turn.limits.max_outbound_bytes,
                            mode,
                        )
                    };
                    Ok(None)
                }
                BranchError::Second(error) => {
                    mode.diagnostic(&error);
                    let code = ErrorCode::from(flow::raw::Failure::reject(&error));
                    drop(error);
                    Err(match freed {
                        Ok(()) => code,
                        Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
                    })
                }
            };
        }
        let target = base.cast::<Product<'d, I, Q, admit::Open>>();
        unsafe {
            ptr::addr_of_mut!((*target.as_ptr()).prefix).write(id);
            ptr::addr_of_mut!((*target.as_ptr()).head).write(fields);
            ptr::addr_of_mut!((*target.as_ptr()).tag).write(recv);
        }
        return Ok(Some(selected));
    };
    let mut backing = selected.into_uninit();
    let row = unsafe { backing.as_mut_ptr().as_mut().assume_init_read() };
    let release = if FINISHED {
        let previous = base.cast::<task::Buffered<
            'd,
            I,
            ParsedHead<Q>,
            task::Buffer<'d, Q>,
            admit::Buffered,
        >>();
        let body = unsafe {
            backing.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                (*previous.as_ptr()).body
            )))
        };
        body.release()
    } else {
        let body = unsafe {
            backing.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                (*previous.as_ptr()).body
            )))
        };
        body.release()
    };
    let released = release.try_abandon(ledger, &mut mode.body(call));
    let row = row.into_uninit();
    released.map_err(|error| payload::Error::Body(body::Error::Credit(error)).code())?;
    let Some(code) = rejected else {
        return Err(ErrorCode::RefusedStream);
    };
    unsafe {
        response::raw::Status::<I::Tag>::install::<I, X::Conn, _, 9, true>(
            row,
            code,
            carrier.protocol().queued() >= turn.limits.max_outbound_bytes,
            mode,
        )
    };
    Ok(None)
}
