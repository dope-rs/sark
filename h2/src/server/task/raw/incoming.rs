use crate::{
    conn::event,
    frame::numbers::{self, ErrorCode},
    server::{
        self, RequestHead,
        app::Response,
        payload, response,
        task::{Connection, identify, timers::Transitions},
    },
    stream,
};
use o3::{
    depot::{array::Index, queue::indexed::lanes::entry},
    mem::slot,
};
use sark_core::{
    body::{self, admit, credit, flow},
    deadline::timeline::Transition,
    decode::incoming,
    life::{self, exchange},
    manifold::{
        schedule::{ControlTurn, Entry},
        stream::Boundary,
        task::response::State,
    },
    request,
    route::{self, guard},
};
use sark_http::{field::metadata::section::rules, method::Method};
use std::{
    convert::Infallible,
    mem::{self, offset_of},
    ops::ControlFlow,
    ptr::{self, NonNull},
};

/// # Safety
/// The native Head and Body layouts match this original row's selected variants.
pub unsafe trait Incoming<'d>: Sized {
    type HeadTag: Copy;
    type BodyTag: Copy;
    type BodyState;
    fn state(value: &Self::BodyState) -> State;
    const HEAD: Self::HeadTag;
    const BODY: Self::BodyTag;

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
    /// The selected row holds both Buffered layouts, tags, and the original credit loan.
    unsafe fn receive<
        F,
        E,
        O,
        Owner: Copy,
        M,
        C,
        H,
        Tag: Copy,
        Prefix,
        const N: usize,
        const TASK: bool,
        const DATA: usize,
        const READY: usize,
    >(
        carrier: &mut Connection<'d, F, E>,
        owner: Owner,
        limits: &server::Config,
        mut selected: credit::raw::Loan<
            slot::Occupied<'_, entry::raw::Slot<'_, stream::Key, Self, N, true>>,
            O,
        >,
        done_tag: Tag,
        ready: [Tag; READY],
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mode: &mut M,
    ) where
        F: rules::Policy,
        E: event::Evidence,
        O: credit::Origin,
        C: flow::raw::Buffer<'d>,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    {
        use crate::server::task::input::reject::raw::close;
        const {
            assert!(DATA <= 1 && READY <= 1);
            assert!(
                READY == 0
                    || offset_of!(incoming::raw::Buffered<Tag,H,flow::raw::Receiver<'d,C,Infallible,Infallible,admit::Buffered>,Prefix>,body)
                        == offset_of!(incoming::raw::Buffered<Tag,H,flow::raw::Receiver<'d,C,Infallible,Infallible,admit::Buffered,C::Parts>,Prefix>,body)
            );
        }
        let original = selected.as_mut_ptr();
        let pointer = unsafe { (*original.as_ptr()).as_mut_ptr() };
        let mut root = unsafe { selected.project(pointer.cast::<Self>()) }.into_uninit();
        let metadata = unsafe { original.as_ptr().read() };
        let storage = root.as_mut_ptr();
        let selected = storage.cast::<incoming::raw::Buffered<
            Tag,
            H,
            flow::raw::Receiver<'d, C, Infallible, Infallible>,
            Prefix,
        >>();
        let finished = storage.cast::<incoming::raw::Buffered<
            Tag,
            H,
            flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
            Prefix,
        >>();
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
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::BodyProgress);
            }
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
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
                        carrier.ingress_root(),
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
                            M::diagnostic(mode, &error);
                        }
                        break 'receive (receiver, payload::Error::Body(error).code());
                    }
                    Err(flow::PushError::Codec(rejected)) => {
                        drop(evidence);
                        let code;
                        if TASK {
                            M::diagnostic(mode, rejected.error());
                            code = ErrorCode::from(<C as flow::raw::Buffer<'d>>::reject_join(
                                rejected.error(),
                            ));
                            drop(rejected);
                            drop(permit);
                        } else {
                            let (source, error) = rejected.into_parts();
                            code =
                                ErrorCode::from(<C as flow::raw::Buffer<'d>>::reject_join(&error));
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
                drop(receiver.into_uninit());
                drop(root);
                drop(unsafe { metadata.assume_init() });
                return;
            }
            drop(receiver.into_uninit());
            let body = match unsafe {
                incoming::raw::Buffered::<
                    Tag,
                    H,
                    flow::raw::Receiver<'d, C, Infallible, Infallible>,
                    Prefix,
                >::buffer(&mut root)
            } {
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
                        M::diagnostic(mode, &error);
                    }
                    break 'receive (receiver, payload::Error::Body(error).code());
                }
            };
            if TASK {
                unsafe { ptr::addr_of_mut!((*selected.as_ptr()).tag).write(done_tag) };
            }
            for tag in ready {
                let body = body.admit(ledger, &mut evidence);
                drop(body.into_uninit());
                credit::Mutation::BuildReady.record(&mut evidence);
                drop(evidence);
                drop(root);
                unsafe { ptr::addr_of_mut!((*selected.as_ptr()).tag).write(tag) };
                let mut metadata = unsafe { metadata.assume_init() };
                metadata.move_to_back(if carrier.queued() >= limits.max_outbound_bytes {
                    Index::<N>::at::<4>()
                } else {
                    Index::<N>::at::<0>()
                });
                if let Some(observer) = mode.observer() {
                    Transitions::transition(observer, call.stream(), Transition::ResponseReady);
                }
                return;
            }
            drop(evidence);
            drop(body.into_uninit());
            drop(root);
            if !TASK {
                unsafe { ptr::addr_of_mut!((*selected.as_ptr()).tag).write(done_tag) };
            }
            let mut metadata = unsafe { metadata.assume_init() };
            if !TASK {
                metadata.move_to_back(if carrier.queued() >= limits.max_outbound_bytes {
                    Index::<N>::at::<4>()
                } else {
                    Index::<N>::at::<0>()
                });
            }
            return;
        };
        let vacant = metadata.into_uninit();
        let prefix = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*selected.as_ptr()).prefix)
                    .cast::<mem::MaybeUninit<Prefix>>(),
            )
            .assume_init()
        };
        let head = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*selected.as_ptr()).head).cast::<mem::MaybeUninit<H>>(),
            )
            .assume_init()
        };
        drop(prefix);
        drop(head);
        let release = receiver.release();
        let code = match release.try_abandon(ledger, &mut mode.body(call)) {
            Ok(()) => code,
            Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
        };
        drop(root);
        drop(vacant);
        if TASK {
            close::<_, _, _, _, true>(carrier, call, code, mode);
        } else {
            carrier.streams().cancel(key, code);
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
        mut input: credit::raw::Loan<
            slot::Occupied<'_, entry::raw::Slot<'_, stream::Key, Self, N, true>>,
            O,
        >,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F, E>,
        owner: C,
        mode: &mut M,
    ) where
        O: credit::Origin,
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
    {
        use crate::server::task::input::reject::raw::close;
        const {
            assert!(DATA <= 1);
        }
        let key = input.key();
        let call = identify(owner, key);
        if DATA != 0 {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::BodyProgress);
            }
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
        }
        for data in data {
            data.discard();
        }
        if DATA == 0 {
            drop(input.into_uninit());
            return;
        }
        let original = input.as_mut_ptr();
        let pointer = unsafe { (*original.as_ptr()).as_mut_ptr() }.cast::<B>();
        let input = unsafe { input.project(pointer) };
        let row = unsafe { original.as_ptr().read() };
        let vacant = row.into_uninit();
        let released = input.release().try_abandon(ledger, &mut mode.body(call));
        drop(vacant);
        let code = match released {
            Ok(()) => numbers::ErrorCode::ProtocolError,
            Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
        };
        if TASK {
            close::<_, _, _, _, true>(carrier, call, code, mode);
        } else {
            carrier.streams().cancel(key, code);
        }
    }

    fn output<O, C: Copy, M, const N: usize, const DATA: usize, const OBSERVE: bool>(
        input: credit::raw::Loan<slot::Occupied<'_, Entry<'_, stream::Key, Self, N>>, O>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        owner: C,
        mode: &mut M,
    ) where
        O: credit::Origin,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
    {
        const {
            assert!(DATA <= 1);
        }
        if OBSERVE && DATA != 0 {
            let call = identify(owner, input.key());
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::BodyProgress);
            }
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
        }
        for data in data {
            data.discard();
        }
        drop(input.into_uninit());
    }

    /// # Safety
    /// The row owns the guarded Buffered product and its original credit loan.
    unsafe fn guard_end<'row, 'value, Q, C, G, S, Tag: Copy, O, F, Owner: Copy, M, P>(
        selected: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, Self, 9>>, O>,
        method: &Method,
        ready: Tag,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        owner: Owner,
        limits: &server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> (
        ControlFlow<numbers::ErrorCode>,
        ControlTurn<crate::conn::DataBlock>,
    )
    where
        Q: route::Schema<Body = C>,
        Q::Head: request::Read<Q>,
        C: flow::raw::Buffer<'d>,
        G: guard::Guard<S>,
        O: credit::Origin,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<Owner, stream::Key>>,
    {
        use crate::server::task::input::guard::raw::{check, project_request};
        let selected = match unsafe {
            check::<
                Self,
                Q,
                flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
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
        } {
            Ok(selected) => selected,
            Err(control) => return (control, ControlTurn::idle()),
        };
        let mut selected = unsafe {
            project_request::<
                Self,
                Q,
                flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
                mem::MaybeUninit<response::Head<'d>>,
                Tag,
                O,
                9,
            >(selected, ready)
        };
        let metadata = selected.as_mut_ptr();
        let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() }.cast::<incoming::raw::Buffered<
            Tag,
            RequestHead<Q>,
            flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
            mem::MaybeUninit<response::Head<'d>>,
        >>();
        let body = unsafe {
            selected.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                (*pointer.as_ptr()).body
            )))
        };
        let mut row = unsafe { metadata.as_ptr().read() };
        let call = identify(owner, row.key());
        let mut evidence = mode.body(call);
        let body = body.admit(ledger, &mut evidence);
        drop(evidence);
        drop(body.into_uninit());
        row.move_to_back(if carrier.queued() >= limits.max_outbound_bytes {
            Index::at::<4>()
        } else {
            Index::at::<0>()
        });
        if let Some(observer) = mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        (ControlFlow::Continue(()), ControlTurn::idle())
    }
}
