use crate::{
    block::Plan,
    conn::{event, machine::streams},
    frame::numbers::{self, ErrorCode},
    server::{
        RequestHead, Selected, lane, payload, response,
        task::{Buffered, Connection, identify},
    },
    stream,
};
use o3::mem::slot;
use sark_core::{
    body::{self, admit, credit, flow},
    deadline::{control::Transitions, timeline::Transition},
    life::{self, Mode as _, exchange},
    manifold::{
        schedule::{ControlTurn, WorkClass},
        stream::Boundary,
        task::response::State,
    },
    request,
    route::{self, guard},
};
use sark_http::{field::metadata::section::rules, method::Method};
use std::{
    convert::Infallible,
    mem::offset_of,
    ops::ControlFlow,
    ptr::{self, NonNull},
};

/// # Safety
/// Tag is the row discriminator and BufferedPrefix is its buffered request prefix.
/// HEAD, BODY and STATUS must select their corresponding output layouts.
pub unsafe trait Incoming<'d>: Sized {
    type Tag: Copy;
    type BufferedPrefix;
    type BodyState;
    fn state(value: &Self::BodyState) -> State;
    const HEAD: Self::Tag;
    const STATUS: Self::Tag;
    const BODY: Self::Tag;

    fn reset<C: Copy, F, E, O, M, const LOCAL: bool, const CLOSED: bool>(
        input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F, E>,
        owner: C,
        key: stream::Key,
        mode: &mut M,
        code: numbers::ErrorCode,
    ) -> Result<(), payload::Error>
    where
        F: rules::Policy,
        E: event::Evidence,
        O: credit::Origin,
        M: life::Mode<C, stream::Key>;

    /// # Safety
    /// HEAD and DUPLEX describe this row's active output and its outstanding hold.
    unsafe fn release<
        I,
        O: credit::Origin,
        C: Copy,
        M: life::Mode<C, stream::Key>,
        const HEAD: bool,
        const DUPLEX: bool,
        const LOCAL: bool,
        const CLOSED: bool,
    >(
        mut out: streams::Egress<'_, 'd, Plan>,
        input: credit::raw::Loan<slot::Occupied<'_, I>, O>,
        owner: C,
        key: stream::Key,
        mode: &mut M,
        code: numbers::ErrorCode,
    ) {
        response::raw::retire::<_, _, LOCAL, CLOSED>(out.borrow(), owner, key, mode, code);
        if HEAD {
            let _ = out.discard(key);
        }
        drop(input);
        if DUPLEX {
            unsafe { streams::raw::unhold(out, key) };
        }
    }

    /// # Safety
    /// The selected row holds both Buffered layouts, tags, and the original credit loan.
    unsafe fn receive<
        O,
        X,
        C,
        H,
        const N: usize,
        const TASK: bool,
        const DATA: usize,
        const ADMIT: bool,
    >(
        carrier: &mut Connection<'d, X::Fields, X::Evidence>,
        mut selected: Selected<'_, '_, Self, O, N>,
        done_tag: Self::Tag,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
        ledger: &mut credit::raw::Ledger<'_, O>,
        turn: &mut super::Turn<'_, '_, 'd, X>,
    ) where
        O: credit::Origin,
        C: flow::raw::Buffer<'d>,
        X: lane::Plan<'d>,
    {
        use crate::server::task::input::reject::raw::close;
        const {
            assert!(DATA <= 1);
            assert!(
                !ADMIT
                    || offset_of!(Buffered<'d, Self, H, C, admit::Buffered>, body)
                        == offset_of!(Buffered<'d, Self, H, C, admit::Buffered, C::Parts>, body)
            );
        }
        let owner = turn.owner;
        let mode = &mut *turn.mode;
        let limits = turn.limits;
        let original = selected.as_mut_ptr();
        let pointer = unsafe { (*original.as_ptr()).as_mut_ptr() };
        let mut root = unsafe { selected.project(pointer.cast::<Self>()) }.into_uninit();
        let mut metadata = unsafe { original.as_ptr().read() };
        let storage = root.as_mut_ptr();
        let selected = storage.cast::<Buffered<'d, Self, H, C>>();
        let finished = storage.cast::<Buffered<'d, Self, H, C, admit::Buffered>>();
        let dest = unsafe { ptr::addr_of_mut!((*finished.as_ptr()).body) };
        let key = metadata.key();
        let call = exchange::Id::new(owner, key);
        let mut receiver = unsafe {
            root.reborrow()
                .project(NonNull::new_unchecked(ptr::addr_of_mut!(
                    (*selected.as_ptr()).body
                )))
                .into_slot()
        };
        if DATA != 0 {
            super::progress(call, boundary, mode);
        }
        let (receiver, code) = 'receive: {
            let mut evidence = mode.body(call);
            for data in data {
                let max = receiver.bound();
                let (source, permit) = data.into_parts();
                let result = unsafe {
                    flow::raw::Receiver::join(
                        &mut receiver.reborrow(),
                        ledger,
                        &mut evidence,
                        source,
                        carrier.ingress().root(),
                        limits.request(max),
                        limits.connection(),
                    )
                };
                match result {
                    Ok(()) => drop(permit),
                    Err(flow::PushError::Body(error)) => {
                        drop(permit);
                        drop(evidence);
                        if TASK {
                            mode.diagnostic(&error);
                        }
                        break 'receive (receiver, payload::Error::Body(error).code());
                    }
                    Err(flow::PushError::Codec(rejected)) => {
                        drop(evidence);
                        let code;
                        if TASK {
                            mode.diagnostic(rejected.error());
                            code = ErrorCode::from(flow::raw::Failure::reject(rejected.error()));
                            drop(rejected);
                            drop(permit);
                        } else {
                            let (source, error) = rejected.into_parts();
                            code = ErrorCode::from(flow::raw::Failure::reject(&error));
                            drop(source);
                            drop(permit);
                            drop(error);
                        }
                        break 'receive (receiver, code);
                    }
                }
            }
            if DATA != 0 && matches!(boundary, Boundary::More) {
                drop(evidence);
                receiver.into_uninit();
                return;
            }
            receiver.into_uninit();
            let body = match unsafe { Buffered::<'d, Self, H, C>::buffer(&mut root) } {
                Ok(()) => unsafe {
                    root.reborrow()
                        .project(NonNull::new_unchecked(dest))
                        .into_slot()
                },
                Err(error) => {
                    let receiver = unsafe {
                        root.reborrow()
                            .project(NonNull::new_unchecked(ptr::addr_of_mut!(
                                (*selected.as_ptr()).body
                            )))
                            .into_slot()
                    };
                    drop(evidence);
                    if TASK {
                        mode.diagnostic(&error);
                    }
                    break 'receive (receiver, payload::Error::Body(error).code());
                }
            };
            if TASK {
                unsafe { ptr::addr_of_mut!((*selected.as_ptr()).tag).write(done_tag) };
            }
            if ADMIT {
                body.admit(ledger, &mut evidence).into_uninit();
                credit::Mutation::BuildReady.record(&mut evidence);
            } else {
                body.into_uninit();
            }
            drop(evidence);
            if !TASK {
                unsafe { ptr::addr_of_mut!((*selected.as_ptr()).tag).write(done_tag) };
            }
            if ADMIT || !TASK {
                metadata.move_to_back(
                    WorkClass::Control
                        .egress_lane(carrier.protocol().queued() >= limits.max_outbound_bytes),
                );
            }
            if ADMIT && let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::ResponseReady);
            }
            return;
        };
        metadata.into_uninit();
        let prefix =
            unsafe { slot::raw::Adopt::occupied(ptr::addr_of_mut!((*selected.as_ptr()).prefix)) };
        let head =
            unsafe { slot::raw::Adopt::occupied(ptr::addr_of_mut!((*selected.as_ptr()).head)) };
        drop(prefix);
        drop(head);
        let release = receiver.release();
        let code = match release.try_abandon(ledger, &mut mode.body(call)) {
            Ok(()) => code,
            Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
        };
        if TASK {
            close::<_, _, true>(carrier.egress(), call, code, mode);
        } else {
            carrier.egress().cancel(key, code);
        }
    }

    /// # Safety
    /// The selected row holds B and its original credit loan.
    unsafe fn finished<
        B: body::Release,
        O,
        C: Copy,
        F,
        E,
        M,
        const N: usize,
        const TASK: bool,
        const DATA: usize,
    >(
        input: Selected<'_, '_, Self, O, N>,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F, E>,
        owner: C,
        mode: &mut M,
    ) where
        O: credit::Origin,
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, stream::Key, Observer: Transitions<stream::Key>>,
    {
        use crate::server::task::input::reject::raw::close;
        let key = input.key();
        let call = identify(owner, key);
        let Some(code) = (unsafe {
            super::discard_finished::<B, _, _, _, _, N, DATA>(
                input, data, boundary, ledger, call, mode,
            )
        }) else {
            return;
        };
        if TASK {
            close::<_, _, true>(carrier.egress(), call, code, mode);
        } else {
            carrier.egress().cancel(key, code);
        }
    }

    fn output<O, C: Copy, M, const N: usize, const DATA: usize, const OBSERVE: bool>(
        input: Selected<'_, '_, Self, O, N>,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
        owner: C,
        mode: &mut M,
    ) where
        O: credit::Origin,
        M: life::Mode<C, stream::Key, Observer: Transitions<stream::Key>>,
    {
        const {
            assert!(DATA <= 1);
        }
        if OBSERVE && DATA != 0 {
            let call = identify(owner, input.key());
            super::progress(call, boundary, mode);
        }
        for data in data {
            data.discard();
        }
        input.into_uninit();
    }

    /// # Safety
    /// The row owns the guarded Buffered product and its original credit loan.
    unsafe fn guard_end<'row, 'value, Q, G, S, O, X>(
        selected: Selected<'row, 'value, Self, O, 9>,
        method: &Method,
        ready: Self::Tag,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, X::Fields>,
        turn: &mut super::Turn<'_, '_, 'd, X>,
    ) -> (
        ControlFlow<numbers::ErrorCode>,
        ControlTurn<crate::conn::DataBlock>,
    )
    where
        Q: route::Schema,
        Q::Head: request::Read<Q>,
        G: guard::Guard<S>,
        O: credit::Origin,
        X: lane::Plan<'d, Evidence = event::Retirement>,
    {
        use crate::server::task::input::guard::raw::{check, project_request};
        let selected = match unsafe {
            check::<
                Self,
                Q,
                flow::raw::Receiver<'d, Q::Body, Infallible, Infallible, admit::Buffered>,
                G,
                S,
                O,
                X,
                false,
            >(selected, method, app, ledger, carrier, turn)
        } {
            Ok(selected) => selected,
            Err(control) => return (control, ControlTurn::idle()),
        };
        let mut selected = unsafe {
            project_request::<
                Self,
                Q,
                flow::raw::Receiver<'d, Q::Body, Infallible, Infallible, admit::Buffered>,
                O,
            >(selected, ready)
        };
        let metadata = selected.as_mut_ptr();
        let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() }.cast::<Buffered<
            'd,
            Self,
            RequestHead<Q>,
            Q::Body,
            admit::Buffered,
        >>();
        let body = unsafe {
            selected.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                (*pointer.as_ptr()).body
            )))
        };
        let mut row = unsafe { metadata.as_ptr().read() };
        let call = identify(turn.owner, row.key());
        let mut evidence = turn.mode.body(call);
        let body = body.admit(ledger, &mut evidence);
        drop(evidence);
        body.into_uninit();
        row.move_to_back(
            WorkClass::Control
                .egress_lane(carrier.protocol().queued() >= turn.limits.max_outbound_bytes),
        );
        if let Some(observer) = turn.mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        (ControlFlow::Continue(()), ControlTurn::idle())
    }
}
