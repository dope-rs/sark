use crate::{
    conn::event,
    frame::numbers::{self, ErrorCode},
    server::{
        self, ParsedHead,
        app::Response,
        payload, response,
        task::{self, Connection, Product, identify, input::guard, timers::Transitions},
    },
    stream,
};
use dope::core::BranchError;
use o3::mem::slot;
use sark_core::{
    body::{self, admit, credit, flow},
    decode::incoming,
    life::{self, exchange},
    manifold::schedule::Entry,
    request::{Projection, Read},
    route::{self, guard::Guard},
};
use sark_http::{field::metadata::section::rules, method::Method, request::Seq};
use std::{
    convert::Infallible,
    mem::{self, offset_of},
    ops::ControlFlow,
    ptr::{self, NonNull},
};

pub(in crate::server::task) unsafe fn request<
    'row,
    'value,
    'd,
    I,
    Q,
    C,
    G,
    S,
    Tag: Copy,
    O,
    F,
    Owner: Copy,
    M,
    P,
    const FINISHED: bool,
>(
    selected: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, 9>>, O>,
    method: &Method,
    app: &S,
    ids: &Seq<'d>,
    recv: Tag,
    code_tag: Tag,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F>,
    owner: Owner,
    limits: &server::Config,
    mode: &mut M,
    report: &mut P,
) -> Result<
    Option<credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, 9>>, O>>,
    numbers::ErrorCode,
>
where
    I: task::raw::Incoming<'d>,
    Q: route::Own<'d, Infallible, Infallible, Codec = C>,
    Q::Head: Read<Q>,
    C: flow::raw::Codec<'d>,
    C::SeedError: Into<BranchError<C::InitError, C::JoinError>>,
    G: Guard<S>,
    O: credit::Origin,
    F: rules::Policy,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: Response<exchange::Id<Owner, stream::Key>>,
{
    const {
        assert!(size_of::<I>() >= size_of::<Product<'d, Tag, Q, admit::Open>>());
        assert!(align_of::<I>() >= align_of::<Product<'d, Tag, Q, admit::Open>>());
        assert!(size_of::<I>() >= size_of::<Product<'d, Tag, Q, admit::Finished>>());
        assert!(align_of::<I>() >= align_of::<Product<'d, Tag, Q, admit::Finished>>());
        assert!(
            offset_of!(Product<'d, Tag, Q, admit::Open>, head)
                == offset_of!(Product<'d, Tag, Q, admit::Finished>, head)
        );
        assert!(
            offset_of!(Product<'d, Tag, Q, admit::Open>, prefix)
                == offset_of!(Product<'d, Tag, Q, admit::Finished>, prefix)
        );
    }
    let selected = if FINISHED {
        unsafe {
            guard::raw::check::<
                I,
                Q,
                flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible, admit::Buffered>,
                mem::MaybeUninit<response::Head<'d>>,
                Tag,
                G,
                S,
                O,
                F,
                event::Retirement,
                Owner,
                M,
                P,
                9,
                true,
                false,
                false,
            >(selected, method, app, ledger, carrier, owner, mode, report)
        }
    } else {
        unsafe {
            guard::raw::check::<
                I,
                Q,
                flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible>,
                mem::MaybeUninit<response::Head<'d>>,
                Tag,
                G,
                S,
                O,
                F,
                event::Retirement,
                Owner,
                M,
                P,
                9,
                true,
                false,
                false,
            >(selected, method, app, ledger, carrier, owner, mode, report)
        }
    };
    let selected = match selected {
        Ok(selected) => selected,
        Err(ControlFlow::Continue(())) => return Ok(None),
        Err(ControlFlow::Break(code)) => return Err(code),
    };
    let mut root = mem::ManuallyDrop::new(selected.into_uninit());
    let metadata = root.as_mut_ptr().cast::<Entry<'row, stream::Key, I, 9>>();
    let base = unsafe { (*metadata.as_ptr()).as_mut_ptr() };
    let call = identify(owner, unsafe { (*metadata.as_ptr()).key() });
    let previous = base.cast::<incoming::raw::Buffered<
        Tag,
        ParsedHead<Q>,
        flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible>,
        mem::MaybeUninit<response::Head<'d>>,
    >>();
    let head = unsafe { ptr::addr_of!((*previous.as_ptr()).head).read() };
    let head = <Q::Head as Read<Q>>::project(head);
    let id = match ids.try_next() {
        Ok(id) => id,
        Err(_) => {
            drop(head);
            let released = if FINISHED {
                let loan = root.reborrow();
                let previous = base.cast::<incoming::raw::Buffered<
                    Tag,
                    ParsedHead<Q>,
                    flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible, admit::Buffered>,
                    mem::MaybeUninit<response::Head<'d>>,
                >>();
                let body = unsafe {
                    loan.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                        (*previous.as_ptr()).body
                    )))
                    .into_slot()
                };
                body.release().try_abandon(ledger, &mut mode.body(call))
            } else {
                let loan = root.reborrow();
                let body = unsafe {
                    loan.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                        (*previous.as_ptr()).body
                    )))
                    .into_slot()
                };
                body.release().try_abandon(ledger, &mut mode.body(call))
            };
            let row = unsafe {
                root.as_mut_ptr()
                    .cast::<Entry<'row, stream::Key, I, 9>>()
                    .as_ptr()
                    .read()
            };
            drop(row.into_uninit());
            return Err(match released {
                Ok(()) => numbers::ErrorCode::RefusedStream,
                Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
            });
        }
    };
    let fields = match Q::fields(<Q::Head as Projection<Q>>::retain(head), id) {
        Ok(fields) => fields,
        Err(error) => {
            let code = Q::reject(error).status();
            let released = if FINISHED {
                let loan = root.reborrow();
                let previous = base.cast::<incoming::raw::Buffered<
                    Tag,
                    ParsedHead<Q>,
                    flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible, admit::Buffered>,
                    mem::MaybeUninit<response::Head<'d>>,
                >>();
                let body = unsafe {
                    loan.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                        (*previous.as_ptr()).body
                    )))
                    .into_slot()
                };
                body.release().try_abandon(ledger, &mut mode.body(call))
            } else {
                let loan = root.reborrow();
                let body = unsafe {
                    loan.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                        (*previous.as_ptr()).body
                    )))
                    .into_slot()
                };
                body.release().try_abandon(ledger, &mut mode.body(call))
            };
            let row = unsafe {
                root.as_mut_ptr()
                    .cast::<Entry<'row, stream::Key, I, 9>>()
                    .as_ptr()
                    .read()
            }
            .into_uninit();
            return match released {
                Ok(()) => {
                    unsafe {
                        response::raw::Status::<Tag>::install::<I, Owner, _, _, _, 9, true>(
                            row,
                            code_tag,
                            code,
                            carrier,
                            limits.max_outbound_bytes,
                            mode,
                        )
                    };
                    Ok(None)
                }
                Err(error) => {
                    drop(row);
                    Err(payload::Error::Body(body::Error::Credit(error)).code())
                }
            };
        }
    };
    let seeded = {
        // SAFETY: Entry retains the full I allocation; no prefix or body loan survives.
        let mut loan = root.reborrow();
        let metadata = loan.as_mut_ptr().cast::<Entry<'row, stream::Key, I, 9>>();
        let storage = unsafe { (*metadata.as_ptr()).as_mut_ptr() }.cast::<mem::MaybeUninit<I>>();
        let mut input = unsafe { loan.project(storage) }.into_vacant();
        if FINISHED {
            unsafe {
                flow::raw::Receiver::<'d, C, Infallible, Infallible, admit::Finished>::seed_at(
                    &mut input,
                    offset_of!(incoming::raw::Buffered<
                        Tag, ParsedHead<Q>,
                        flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible, admit::Buffered>,
                        mem::MaybeUninit<response::Head<'d>>,
                    >, body),
                    offset_of!(Product<'d, Tag, Q, admit::Finished>, body),
                    id,
                )
            }
        } else {
            unsafe {
                flow::raw::Receiver::<'d, C, Infallible, Infallible, admit::Open>::seed_at(
                    &mut input,
                    offset_of!(incoming::raw::Buffered<
                        Tag, ParsedHead<Q>,
                        flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible>,
                        mem::MaybeUninit<response::Head<'d>>,
                    >, body),
                    offset_of!(Product<'d, Tag, Q, admit::Open>, body),
                    id,
                )
            }
        }
    };
    if let Err((release, error)) = seeded {
        drop(fields);
        let freed = release.try_abandon(ledger, &mut mode.body(call));
        let row = unsafe {
            root.as_mut_ptr()
                .cast::<Entry<'row, stream::Key, I, 9>>()
                .as_ptr()
                .read()
        }
        .into_uninit();
        return match error.into() {
            BranchError::First(error) => match freed {
                Ok(()) => {
                    M::diagnostic(mode, &error);
                    let code = C::reject_init(&error).status();
                    drop(error);
                    unsafe {
                        response::raw::Status::<Tag>::install::<I, Owner, _, _, _, 9, true>(
                            row,
                            code_tag,
                            code,
                            carrier,
                            limits.max_outbound_bytes,
                            mode,
                        )
                    };
                    Ok(None)
                }
                Err(reclaim) => {
                    drop(row);
                    M::diagnostic(mode, &error);
                    let _ = C::reject_init(&error).status();
                    drop(error);
                    Err(payload::Error::Body(body::Error::Credit(reclaim)).code())
                }
            },
            BranchError::Second(error) => {
                drop(row);
                M::diagnostic(mode, &error);
                let code = ErrorCode::from(C::reject_join(&error));
                drop(error);
                Err(match freed {
                    Ok(()) => code,
                    Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
                })
            }
        };
    }
    let target = base.cast::<Product<'d, Tag, Q, admit::Open>>();
    unsafe {
        ptr::addr_of_mut!((*target.as_ptr()).prefix).write(id);
        ptr::addr_of_mut!((*target.as_ptr()).head).write(fields);
        ptr::addr_of_mut!((*target.as_ptr()).tag).write(recv);
    }
    let mut root = mem::ManuallyDrop::into_inner(root);
    let metadata = root.as_mut_ptr().cast::<Entry<'row, stream::Key, I, 9>>();
    Ok(Some(unsafe { root.project(metadata) }))
}
