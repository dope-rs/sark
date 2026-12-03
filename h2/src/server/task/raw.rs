use crate::{
    conn::{
        Error, event,
        machine::{self, streams},
        outputs::headers::Encoded,
    },
    frame::numbers::{self, ErrorCode},
    server::{
        self, Target,
        app::{Diagnostic, Response, Select, Turn, respond},
        payload, response,
        task::timers::Transitions,
        task::{RequestTypes, Worker, identify, registry, response::input},
    },
    stream,
};
use core::{convert::Infallible, ops::ControlFlow};
use dope::core::{
    BranchError,
    driver::{
        Local,
        route::Identity,
        schedule::{
            app::{self, Work, step::Flow},
            clock::timer::Timer,
            ready::{self, task::owner},
        },
    },
    executor::task::{
        Fiber, Stream,
        context::{self, Context, wake},
        storage::{
            fixed::schedule::{self, queue, result, selected},
            scope,
        },
    },
};
use dope::manifold::network::listener::conn;
use o3::{
    buffer::{hold, resident, storage::Shared, write},
    depot::{self, array::Index, index::Initialized, map::direct, queue::indexed::lanes::entry},
    mem::{Lease, Return, lease, slot},
};
use sark_core::{
    body::{self, admit, credit, flow},
    deadline::timeline::Transition,
    decode::{Decode, incoming},
    duplex,
    life::{self, exchange, mode, owners},
    manifold::{
        self,
        schedule::{
            ControlTurn, DataTurn, Entry, Insert, Records, Report, Runtime, Vacancy, WorkClass,
        },
        server::drain::Progress,
        stream::Boundary,
        task::{
            self, Body,
            response::{State, StreamSlot},
        },
    },
    request,
    route::{self, guard},
};
use sark_http::{
    field::{
        self,
        metadata::section::{self, rules, state, storage},
    },
    method::Method,
    owner::{Change, Effect, cause},
    payload::response::{dispatch, dispatch::chunk::Chunk, status::Code},
    request::{Id, Seq},
};
use std::{
    borrow::{Borrow, BorrowMut},
    fmt::Debug,
    marker::PhantomData,
    mem::{self, offset_of},
    num::NonZero,
    pin::Pin,
    ptr::{self, NonNull},
    task::Poll,
};

pub trait SyncCases<'d>: RequestTypes<'d> + Decode<'d, Egress: 'd> {
    fn begin<E, C: Copy, P>(
        &self,
        head: state::RetainedHead<
            <Self::Plan as section::Policy>::Block,
            state::Selected<Self::Plan>,
        >,
        requests: &mut Requests<'d, Self, 7>,
        carrier: &mut Connection<'d, Self::Plan, E>,
        key: stream::Key,
        boundary: Boundary,
        owner: C,
        work: Work<'_, 'd>,
        limits: server::Config,
        report: &mut P,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        E: event::Evidence,
        P: Diagnostic<Infallible, C>;

    fn data<O: credit::Origin, E, const DATA: usize>(
        &self,
        input: credit::raw::Loan<slot::Occupied<'_, Entry<'_, stream::Key, Self::Incoming, 7>>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, Self::Plan, E>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        limits: server::Config,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        E: event::Evidence;

    unsafe fn select<O: credit::Origin, E, C: Copy, P>(
        &self,
        input: credit::raw::Loan<slot::Occupied<'_, Entry<'_, stream::Key, Self::Incoming, 7>>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, Self::Plan, E>,
        owner: C,
        limits: server::Config,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        E: event::Evidence,
        P: Diagnostic<Infallible, C>;
}

pub trait Cases<'d, ID: Identity + 'd>: Worker<'d, ID> {
    fn begin<M, P>(
        self: Pin<&mut Self>,
        head: state::RetainedHead<
            <Self::Plan as section::Policy>::Block,
            state::Selected<Self::Plan>,
        >,
        requests: &mut Requests<'d, Self, 9>,
        carrier: &mut Connection<'d, Self::Plan>,
        key: stream::Key,
        boundary: Boundary,
        owner: conn::Id<'d, ID>,
        parent: ready::Target<'d>,
        tasks: &mut registry::Table,
        index: &mut direct::Table<stream::Key, Self::Task>,
        work: Work<'_, 'd>,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>;

    fn begin_prefix<M, P, const PREFIX: usize>(
        self: Pin<&mut Self>,
        head: state::RetainedHead<
            <rules::RetainRaw<PREFIX> as section::Policy>::Block,
            state::Selected<rules::RetainRaw<PREFIX>>,
        >,
        requests: &mut Requests<'d, Self, 9>,
        carrier: &mut Connection<'d, rules::RetainRaw<PREFIX>>,
        key: stream::Key,
        boundary: Boundary,
        owner: conn::Id<'d, ID>,
        parent: ready::Target<'d>,
        tasks: &mut registry::Table,
        index: &mut direct::Table<stream::Key, Self::Task>,
        work: Work<'_, 'd>,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>;

    fn data<O: credit::Origin, F, M, P, const DATA: usize>(
        self: Pin<&mut Self>,
        input: credit::raw::Loan<slot::Occupied<'_, Entry<'_, stream::Key, Self::Incoming, 9>>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        owner: conn::Id<'d, ID>,
        parent: ready::Target<'d>,
        tasks: &mut registry::Table,
        index: &mut direct::Table<stream::Key, Self::Task>,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>;

    unsafe fn select<O: credit::Origin, F, M, P, const LANE: usize>(
        self: Pin<&mut Self>,
        input: credit::raw::Loan<slot::Occupied<'_, Entry<'_, stream::Key, Self::Incoming, 9>>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        parent: ready::Target<'d>,
        tasks: &mut registry::Table,
        index: &mut direct::Table<stream::Key, Self::Task>,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>;

    unsafe fn finished<
        'row,
        'value,
        'task,
        'brand,
        'env,
        Q,
        C,
        Tag: Copy,
        O,
        Flat,
        Case,
        Future,
        S,
        K,
        F,
        M,
        const TOTAL: usize,
        const INDEX: usize,
        const QUOTA: usize,
        const LIVE: bool,
    >(
        row: entry::raw::Slot<'row, stream::Key, Self::Incoming, 9, LIVE>,
        mut value: credit::raw::Loan<
            slot::Occupied<'value, Product<'d, Tag, Q, admit::Finished>>,
            O,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        budget: NonZero<usize>,
        carrier: &mut Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        parent: ready::Target<'d>,
        registry: &mut registry::Table,
        index: &mut direct::Table<stream::Key, schedule::Id<'brand, 'd, ID>>,
        tasks: Pin<
            &'task mut scope::Scope<
                'brand,
                schedule::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
            >,
        >,
        quotas: &mut [u32; TOTAL],
        tag: Case,
        maker: &K,
        app: &&'env S,
        timer: &Timer<'d>,
        mode: &mut M,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        'd: 'env,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        Flat: task::Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy + selected::Variant<Flat, Value = selected::Future<Case, Future, Id<'d>>>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        const {
            assert!(QUOTA <= 1);
        }
        let key = row.key();
        let call = identify(owner, key);
        let mut evidence = mode.body(call);
        let receiver = incoming::raw::Buffered::body(value.reborrow());
        let part = match flow::raw::Codec::step_closed(receiver, ledger, &mut evidence, budget) {
            Poll::Pending => {
                drop(evidence);
                drop(value.into_uninit());
                let mut row = unsafe { row.assume_init() };
                row.move_to_back(Index::at::<7>());
                return ControlTurn::idle();
            }
            Poll::Ready(Err(error)) => {
                drop(evidence);
                M::diagnostic(mode, &error);
                let code = ErrorCode::from(C::reject(&error));
                let code = match unsafe { release_request(row, value, ledger, owner, mode) } {
                    Ok(()) => code,
                    Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
                };
                reset::<ID, Flat, _, _>(
                    carrier, owner, key, code, registry, index, tasks, quotas, mode,
                );
                drop(error);
                return ControlTurn::idle();
            }
            Poll::Ready(Ok(part)) => part,
        };
        let id = value.prefix;
        let request =
            incoming::raw::Buffered::request::<Q, _, _>(value, part, ledger, &mut evidence);
        drop(evidence);
        unsafe {
            admit::<ID, Self::Incoming, _, Flat, Case, Future, S, K, F, M, TOTAL, INDEX, QUOTA, LIVE>(
                row, request, id, carrier, owner, parent, registry, index, tasks, quotas, tag,
                maker, app, timer, mode,
            )
        }
    }

    unsafe fn open<'row, 'value, 'brand, Flat, Q, C, Tag: Copy, O, F, M, const LIVE: bool>(
        row: entry::raw::Slot<'row, stream::Key, Self::Incoming, 9, LIVE>,
        mut value: credit::raw::Loan<slot::Occupied<'value, Product<'d, Tag, Q, admit::Open>>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        budget: NonZero<usize>,
        carrier: &mut Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        registry: &mut registry::Table,
        index: &mut direct::Table<stream::Key, schedule::Id<'brand, 'd, ID>>,
        tasks: Pin<
            &mut scope::Scope<
                'brand,
                schedule::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
            >,
        >,
        quotas: &mut Flat::Quotas,
        mode: &mut M,
    ) where
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        F: rules::Policy,
        Flat: task::Storage<'d>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        let call = identify(owner, row.key());
        let progress = {
            let mut evidence = mode.body(call);
            flow::raw::Codec::poll_open(
                incoming::raw::Buffered::body(value.reborrow()),
                ledger,
                &mut evidence,
                budget,
            )
        };
        unsafe {
            open_result::<ID, Self::Incoming, Flat, C, _, _, _, _, LIVE>(
                row, value, progress, ledger, carrier, owner, registry, index, tasks, quotas, mode,
            )
        };
    }

    unsafe fn consume<
        'row,
        'value,
        'task,
        'brand,
        'env,
        Q,
        C,
        Tag: Copy,
        O,
        Flat,
        Case,
        Future,
        S,
        K,
        F,
        M,
        const TOTAL: usize,
        const INDEX: usize,
        const QUOTA: usize,
        const LIVE: bool,
        const DATA: usize,
    >(
        row: entry::raw::Slot<'row, stream::Key, Self::Incoming, 9, LIVE>,
        mut value: credit::raw::Loan<slot::raw::Vacant<'value, Self::Incoming>, O>,
        done_tag: Tag,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        ledger: &mut credit::raw::Ledger<'_, O>,
        budget: NonZero<usize>,
        carrier: &mut Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        parent: ready::Target<'d>,
        registry: &mut registry::Table,
        index: &mut direct::Table<stream::Key, schedule::Id<'brand, 'd, ID>>,
        tasks: Pin<
            &'task mut scope::Scope<
                'brand,
                schedule::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
            >,
        >,
        quotas: &mut [u32; TOTAL],
        tag: Case,
        maker: &K,
        app: &&'env S,
        timer: &Timer<'d>,
        mode: &mut M,
        limits: server::Config,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        'd: 'env,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        Flat: task::Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy + selected::Variant<Flat, Value = selected::Future<Case, Future, Id<'d>>>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        const {
            assert!(DATA <= 1);
        }
        let key = row.key();
        let call = identify(owner, key);
        if DATA != 0 {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::BodyProgress);
            }
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
        }
        let mut evidence = mode.body(call);
        for data in data {
            let (source, permit) = data.into_parts();
            let result = {
                let mut borrowed = value.reborrow();
                let product = borrowed
                    .as_mut_ptr()
                    .cast::<Product<'d, Tag, Q, admit::Open>>();
                let max = unsafe { (*product.as_ptr()).body.bound() };
                let borrowed = unsafe { borrowed.project(product) };
                unsafe {
                    flow::raw::Receiver::join(
                        &mut incoming::raw::Buffered::body(borrowed),
                        ledger,
                        &mut evidence,
                        source,
                        carrier.ingress_root(),
                        limits.request(max),
                        limits.connection(),
                    )
                }
            };
            match result {
                Ok(()) => drop(permit),
                Err(flow::PushError::Body(error)) => {
                    drop(permit);
                    drop(evidence);
                    M::diagnostic(mode, &error);
                    let code = payload::Error::Body(error).code();
                    let product = value
                        .as_mut_ptr()
                        .cast::<Product<'d, Tag, Q, admit::Open>>();
                    let value = unsafe { value.project(product) };
                    let code = match unsafe { release_request(row, value, ledger, owner, mode) } {
                        Ok(()) => code,
                        Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
                    };
                    reset::<ID, Flat, _, _>(
                        carrier, owner, key, code, registry, index, tasks, quotas, mode,
                    );
                    return ControlTurn::idle();
                }
                Err(flow::PushError::Codec(error)) => {
                    drop(evidence);
                    M::diagnostic(mode, error.error());
                    let code = ErrorCode::from(C::reject_join(error.error()));
                    drop(error);
                    drop(permit);
                    let product = value
                        .as_mut_ptr()
                        .cast::<Product<'d, Tag, Q, admit::Open>>();
                    let value = unsafe { value.project(product) };
                    let code = match unsafe { release_request(row, value, ledger, owner, mode) } {
                        Ok(()) => code,
                        Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
                    };
                    reset::<ID, Flat, _, _>(
                        carrier, owner, key, code, registry, index, tasks, quotas, mode,
                    );
                    return ControlTurn::idle();
                }
            }
        }
        if DATA != 0 && matches!(boundary, Boundary::More) {
            let mut borrowed = value.reborrow();
            let product = borrowed
                .as_mut_ptr()
                .cast::<Product<'d, Tag, Q, admit::Open>>();
            let progress = flow::raw::Codec::poll_open(
                incoming::raw::Buffered::body(unsafe { borrowed.project(product) }),
                ledger,
                &mut evidence,
                budget,
            );
            drop(evidence);
            let product = value
                .as_mut_ptr()
                .cast::<Product<'d, Tag, Q, admit::Open>>();
            let value = unsafe { value.project(product) };
            unsafe {
                open_result::<ID, Self::Incoming, Flat, C, _, _, _, _, LIVE>(
                    row, value, progress, ledger, carrier, owner, registry, index, tasks, quotas,
                    mode,
                )
            };
            return ControlTurn::idle();
        }
        if let Err(error) =
            unsafe { Product::<'d, Tag, Q, admit::Open>::close(&mut value, done_tag) }
        {
            let product = value
                .as_mut_ptr()
                .cast::<Product<'d, Tag, Q, admit::Open>>();
            let value = unsafe { value.project(product) };
            drop(evidence);
            M::diagnostic(mode, &error);
            let code = payload::Error::Body(error).code();
            let code = match unsafe { release_request(row, value, ledger, owner, mode) } {
                Ok(()) => code,
                Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
            };
            reset::<ID, Flat, _, _>(
                carrier, owner, key, code, registry, index, tasks, quotas, mode,
            );
            return ControlTurn::idle();
        }
        let target = value
            .as_mut_ptr()
            .cast::<Product<'d, Tag, Q, admit::Finished>>();
        let value = unsafe { value.project(target) };
        drop(evidence);
        unsafe {
            Self::finished::<Q, C, Tag, O, Flat, Case, Future, S, K, F, M, TOTAL, INDEX, QUOTA, LIVE>(
                row, value, ledger, budget, carrier, owner, parent, registry, index, tasks, quotas,
                tag, maker, app, timer, mode,
            )
        }
    }

    unsafe fn closed<
        'row,
        'value,
        'brand,
        Flat,
        Q,
        C,
        Tag: Copy,
        O,
        F,
        M,
        const LIVE: bool,
        const DATA: usize,
    >(
        row: entry::raw::Slot<'row, stream::Key, Self::Incoming, 9, LIVE>,
        value: credit::raw::Loan<slot::Occupied<'value, Product<'d, Tag, Q, admit::Finished>>, O>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        registry: &mut registry::Table,
        index: &mut direct::Table<stream::Key, schedule::Id<'brand, 'd, ID>>,
        tasks: Pin<
            &mut scope::Scope<
                'brand,
                schedule::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
            >,
        >,
        quotas: &mut Flat::Quotas,
        mode: &mut M,
    ) where
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        F: rules::Policy,
        Flat: task::Storage<'d>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        const {
            assert!(DATA <= 1);
        }
        if DATA == 0 {
            drop(value.into_uninit());
            drop(unsafe { row.assume_init() });
            return;
        }
        let key = row.key();
        let call = identify(owner, key);
        if let Some(observer) = mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::BodyProgress);
        }
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(call));
        }
        for data in data {
            data.discard();
        }
        let code = match unsafe { release_request(row, value, ledger, owner, mode) } {
            Ok(()) => numbers::ErrorCode::ProtocolError,
            Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
        };
        reset::<ID, Flat, _, _>(
            carrier, owner, key, code, registry, index, tasks, quotas, mode,
        );
    }

    unsafe fn start<
        'task,
        'brand,
        'env,
        Q,
        C,
        Tag: Copy,
        Flat,
        Case,
        Future,
        S,
        K,
        F,
        M,
        const TOTAL: usize,
        const INDEX: usize,
        const QUOTA: usize,
    >(
        requests: &mut Runtime<stream::Key, Self::Incoming, crate::conn::DataBlock, 9>,
        account: &mut credit::raw::Account,
        key: stream::Key,
        head: RequestHead<Q>,
        length: Option<usize>,
        max_body: usize,
        boundary: Boundary,
        ids: &Seq<'d>,
        [open_tag, done_tag, code_tag]: [Tag; 3],
        carrier: &mut Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        parent: ready::Target<'d>,
        registry: &mut registry::Table,
        index: &mut direct::Table<stream::Key, schedule::Id<'brand, 'd, ID>>,
        tasks: Pin<
            &'task mut scope::Scope<
                'brand,
                schedule::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
            >,
        >,
        quotas: &mut [u32; TOTAL],
        tag: Case,
        maker: &K,
        app: &&'env S,
        timer: &Timer<'d>,
        mode: &mut M,
        limits: server::Config,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        'd: 'env,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        Flat: task::Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy + selected::Variant<Flat, Value = selected::Future<Case, Future, Id<'d>>>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        account.scope(|mut ledger| {
            let selected = {
                let requests: &mut Records<stream::Key, Self::Incoming, 9> = requests;
                requests.try_vacant(key, ())
            };
            let mut selected = mem::ManuallyDrop::new(selected);
            let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let call = identify(owner, key);
            let start = match admit::Plan::new(
                <C::Buffer as flow::raw::Buffer<'d>>::INTAKE.retention(),
                max_body,
                admit::Length::from_option(length),
            )
            .try_start(limits.max_request_body_bytes, boundary)
            {
                Ok(start) => start,
                Err(error) => {
                    if matches!(boundary, Boundary::End) {
                        mode.observe(life::Event::InputFinished(call));
                    }
                    let code = payload::Error::Body(error).code();
                    drop(head);
                    drop(input);
                    return Ok(ControlFlow::Break(code));
                }
            };
            mode.observe(life::Event::HeadAdmitted(call));
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
            let id = match ids.try_next() {
                Ok(id) => id,
                Err(_) => {
                    drop(input);
                    drop(head);
                    return Ok(ControlFlow::Break(numbers::ErrorCode::RefusedStream));
                }
            };
            let fields = match Q::fields(<Q::Head as request::Projection<Q>>::retain(head), id)
            {
                Ok(fields) => fields,
                Err(error) => {
                    drop(input);
                    let code = Q::reject(error).status();
                    return Ok(
                        match unsafe {
                            queue_status::<_, Tag, conn::Id<'d, ID>, _, _, _, 9, true>(
                                requests,
                                carrier,
                                key,
                                limits.max_outbound_bytes,
                                code,
                                code_tag,
                                mode,
                            )
                        } {
                            Ok(()) => ControlFlow::Continue(()),
                            Err(code) => ControlFlow::Break(code),
                        },
                    );
                }
            };
            let turn = match unsafe { input.as_mut_ptr().as_ptr().read() } {
                Ok((mut row, ())) => {
                    let pointer = row.as_mut_ptr().cast::<mem::MaybeUninit<Self::Incoming>>();
                    let vacant = unsafe { input.vacate(pointer) };
                    let turn = unsafe {
                        start_async::<
                            ID,
                            Self,
                            Q,
                            C,
                            Tag,
                            _,
                            Flat,
                            Case,
                            Future,
                            S,
                            K,
                            F,
                            M,
                            TOTAL,
                            INDEX,
                            QUOTA,
                        >(
                            row,
                            vacant,
                            fields,
                            id,
                            start,
                            [open_tag, done_tag, code_tag],
                            &mut ledger,
                            carrier,
                            owner,
                            parent,
                            registry,
                            index,
                            tasks,
                            quotas,
                            tag,
                            maker,
                            app,
                            timer,
                            mode,
                            limits,
                        )
                    };
                    turn
                }
                Err(slot) => {
                    return match start {
                        admit::Start::Open(track) => {
                            let mut memory = mem::MaybeUninit::uninit();
                            let body =
                                C::start::<
                                    Infallible,
                                    Infallible,
                                    <C::Buffer as flow::raw::Buffer<'d>>::Credit,
                                    usize,
                                >(
                                    slot::raw::Vacant::new(&mut memory),
                                    id,
                                    Default::default(),
                                    track,
                                );
                            let body = match body {
                                Ok(body) => {
                                    let mut body = mem::ManuallyDrop::new(body.into_uninit());
                                    let pointer = unsafe {
                                        NonNull::new_unchecked(body.get_mut().as_mut_ptr())
                                    };
                                    unsafe { input.project(pointer) }
                                }
                                Err(error) => {
                                    let code = C::reject_init(&error).status();
                                    drop(input.into_uninit());
                                    drop(fields);
                                    return Ok(
                                        match unsafe {
                                            queue_status::<_, Tag, conn::Id<'d, ID>, _, _, _, 9, true>(
                                                requests,
                                                carrier,
                                                key,
                                                limits.max_outbound_bytes,
                                                code,
                                                code_tag,
                                                mode,
                                            )
                                        } {
                                            Ok(()) => ControlFlow::Continue(()),
                                            Err(code) => ControlFlow::Break(code),
                                        },
                                    );
                                }
                            };
                            drop(fields);
                            let released = body
                                .release()
                                .try_abandon(&mut ledger, &mut mode.body(call));
                            Err(Error::incoming(slot, released))
                        }
                        admit::Start::Finished(track) => {
                            let mut memory = mem::MaybeUninit::uninit();
                            let body =
                                flow::raw::Receiver::<'d, C, Infallible, Infallible, admit::Finished>::buffered(
                                    slot::raw::Vacant::new(&mut memory),
                                    id,
                                    track.into(),
                                );
                            let body = match body {
                                Ok(body) => {
                                    let mut body = mem::ManuallyDrop::new(body.into_uninit());
                                    let pointer = unsafe {
                                        NonNull::new_unchecked(body.get_mut().as_mut_ptr())
                                    };
                                    unsafe { input.project(pointer) }
                                }
                                Err(error) => {
                                    let code = C::reject_init(&error).status();
                                    drop(input.into_uninit());
                                    drop(fields);
                                    return Ok(
                                        match unsafe {
                                            queue_status::<_, Tag, conn::Id<'d, ID>, _, _, _, 9, true>(
                                                requests,
                                                carrier,
                                                key,
                                                limits.max_outbound_bytes,
                                                code,
                                                code_tag,
                                                mode,
                                            )
                                        } {
                                            Ok(()) => ControlFlow::Continue(()),
                                            Err(code) => ControlFlow::Break(code),
                                        },
                                    );
                                }
                            };
                            drop(fields);
                            let released = body
                                .release()
                                .try_abandon(&mut ledger, &mut mode.body(call));
                            Err(Error::incoming(slot, released))
                        }
                    };
                }
            };
            requests.account(turn);
            Ok(ControlFlow::Continue(()))
        })
    }

    unsafe fn guarded<
        'task,
        'brand,
        'env,
        Q,
        C,
        G,
        Tag: Copy,
        Flat,
        Case,
        Future,
        S,
        K,
        F,
        M,
        P,
        const TOTAL: usize,
        const INDEX: usize,
        const QUOTA: usize,
    >(
        requests: &mut Runtime<stream::Key, Self::Incoming, crate::conn::DataBlock, 9>,
        account: &mut credit::raw::Account,
        key: stream::Key,
        head: ParsedHead<Q>,
        method: &Method,
        length: Option<usize>,
        max_body: usize,
        boundary: Boundary,
        ids: &Seq<'d>,
        [open_tag, done_tag, code_tag]: [Tag; 3],
        [hold_tag, stop_tag]: [Tag; 2],
        carrier: &mut Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        parent: ready::Target<'d>,
        registry: &mut registry::Table,
        index: &mut direct::Table<stream::Key, schedule::Id<'brand, 'd, ID>>,
        tasks: Pin<
            &'task mut scope::Scope<
                'brand,
                schedule::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
            >,
        >,
        quotas: &mut [u32; TOTAL],
        tag: Case,
        maker: &K,
        app: &&'env S,
        timer: &Timer<'d>,
        mode: &mut M,
        report: &mut P,
        limits: server::Config,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        Self::Incoming: OutputLayout<'d, HeadTag = Tag, BodyTag = Tag, BodyState = State>,
        'd: 'env,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        Q::Head: request::Read<Q>,
        G: guard::Guard<S>,
        Flat: task::Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy + selected::Variant<Flat, Value = selected::Future<Case, Future, Id<'d>>>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        account.scope(|mut ledger| {
            let selected = {
                let requests: &mut Records<stream::Key, Self::Incoming, 9> = requests;
                requests.try_vacant(key, ())
            };
            let mut selected = mem::ManuallyDrop::new(selected);
            let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let call = identify(owner, key);
            let start = match admit::Plan::new(
                <C::Buffer as flow::raw::Buffer<'d>>::INTAKE.retention(),
                max_body,
                admit::Length::from_option(length),
            )
            .try_start(limits.max_request_body_bytes, boundary)
            {
                Ok(start) => start,
                Err(error) => {
                    if matches!(boundary, Boundary::End) {
                        mode.observe(life::Event::InputFinished(call));
                    }
                    let code = payload::Error::Body(error).code();
                    drop(head);
                    drop(input);
                    return Ok(ControlFlow::Break(code));
                }
            };
            mode.observe(life::Event::HeadAdmitted(call));
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
            let writable = carrier.queued() < limits.max_outbound_bytes
                && carrier.streams().headers().is_ready();
            let mut row = match unsafe { input.as_mut_ptr().as_ptr().read() } {
                Ok((row, ())) => row,
                Err(error) => {
                    drop(input.into_uninit());
                    drop(head);
                    return if writable {
                        Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm))
                    } else {
                        Err(Error::Incoming(error))
                    };
                }
            };
            let target = row.as_mut_ptr().cast::<mem::MaybeUninit<Self::Incoming>>();
            let vacant = unsafe { input.vacate(target) };
            if !writable {
                unsafe {
                    initialize_buffered::<
                        Self::Incoming,
                        Tag,
                        ParsedHead<Q>,
                        mem::MaybeUninit<response::Head<'d>>,
                        C::Buffer,
                        _,
                        9,
                    >(
                        row,
                        vacant,
                        head,
                        start,
                        [hold_tag, stop_tag],
                        Index::at::<8>(),
                    )
                };
                return Ok(ControlFlow::Continue(()));
            }
            let (row, vacant, head) = match unsafe {
                initial_guard::<
                    Self::Incoming,
                    Q,
                    G,
                    S,
                    _,
                    F,
                    event::Retirement,
                    conn::Id<'d, ID>,
                    M,
                    P,
                    9,
                    true,
                >(
                    row,
                    vacant,
                    head,
                    method,
                    *app,
                    &mut ledger,
                    carrier,
                    owner,
                    mode,
                    report,
                )
            } {
                Ok(request) => request,
                Err(control) => return Ok(control),
            };
            let id = match ids.try_next() {
                Ok(id) => id,
                Err(_) => {
                    drop(vacant);
                    drop(row);
                    drop(head);
                    return Ok(ControlFlow::Break(numbers::ErrorCode::RefusedStream));
                }
            };
            let fields = match Q::fields(<Q::Head as request::Projection<Q>>::retain(head), id) {
                Ok(fields) => fields,
                Err(error) => {
                    drop(vacant);
                    drop(row);
                    let code = Q::reject(error).status();
                    return Ok(
                        match unsafe {
                            queue_status::<_, Tag, conn::Id<'d, ID>, _, _, _, 9, true>(
                                requests,
                                carrier,
                                key,
                                limits.max_outbound_bytes,
                                code,
                                code_tag,
                                mode,
                            )
                        } {
                            Ok(()) => ControlFlow::Continue(()),
                            Err(code) => ControlFlow::Break(code),
                        },
                    );
                }
            };
            let turn = unsafe {
                start_async::<
                    ID,
                    Self,
                    Q,
                    C,
                    Tag,
                    _,
                    Flat,
                    Case,
                    Future,
                    S,
                    K,
                    F,
                    M,
                    TOTAL,
                    INDEX,
                    QUOTA,
                >(
                    row,
                    vacant,
                    fields,
                    id,
                    start,
                    [open_tag, done_tag, code_tag],
                    &mut ledger,
                    carrier,
                    owner,
                    parent,
                    registry,
                    index,
                    tasks,
                    quotas,
                    tag,
                    maker,
                    app,
                    timer,
                    mode,
                    limits,
                )
            };
            requests.account(turn);
            Ok(ControlFlow::Continue(()))
        })
    }

    unsafe fn guard_open<'row, 'value, Q, C, G, S, Tag: Copy, O, F, Owner: Copy, M, P>(
        mut input: credit::raw::Loan<
            slot::Occupied<'value, Entry<'row, stream::Key, Self::Incoming, 9>>,
            O,
        >,
        method: &Method,
        app: &S,
        ids: &Seq<'d>,
        recv: Tag,
        status: Tag,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        owner: Owner,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> ControlFlow<numbers::ErrorCode>
    where
        Self::Incoming: OutputLayout<'d, HeadTag = Tag, BodyTag = Tag, BodyState = State>,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        Q::Head: request::Read<Q>,
        C: flow::raw::Codec<'d>,
        C::SeedError: Into<BranchError<C::InitError, C::JoinError>>,
        G: guard::Guard<S>,
        O: credit::Origin,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<Owner, stream::Key>>,
    {
        let metadata = input.as_mut_ptr();
        let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() }.cast::<incoming::raw::Buffered<
            Tag,
            ParsedHead<Q>,
            flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible>,
            mem::MaybeUninit<response::Head<'d>>,
        >>();
        let len = unsafe { &*ptr::addr_of!((*pointer.as_ptr()).body) }.len();
        match unsafe {
            seed_request::<Self::Incoming, Q, C, G, S, Tag, O, F, Owner, M, P, false>(
                input, method, app, ids, recv, status, ledger, carrier, owner, limits, mode, report,
            )
        } {
            Ok(Some(input)) => {
                let mut metadata = mem::ManuallyDrop::new(input.into_uninit());
                let mut row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                if len != 0 {
                    row.move_to_back(Index::at::<7>());
                }
                ControlFlow::Continue(())
            }
            Ok(None) => ControlFlow::Continue(()),
            Err(code) => ControlFlow::Break(code),
        }
    }

    unsafe fn guard_end<
        'row,
        'value,
        'task,
        'brand,
        'env,
        Q,
        C,
        G,
        Tag: Copy,
        O,
        Flat,
        Case,
        Future,
        S,
        K,
        F,
        M,
        P,
        const TOTAL: usize,
        const INDEX: usize,
        const QUOTA: usize,
    >(
        input: credit::raw::Loan<
            slot::Occupied<'value, Entry<'row, stream::Key, Self::Incoming, 9>>,
            O,
        >,
        method: &Method,
        ids: &Seq<'d>,
        recv: Tag,
        status: Tag,
        ledger: &mut credit::raw::Ledger<'_, O>,
        budget: NonZero<usize>,
        carrier: &mut Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        parent: ready::Target<'d>,
        registry: &mut registry::Table,
        index: &mut direct::Table<stream::Key, schedule::Id<'brand, 'd, ID>>,
        tasks: Pin<
            &'task mut scope::Scope<
                'brand,
                schedule::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
            >,
        >,
        quotas: &mut [u32; TOTAL],
        tag: Case,
        maker: &K,
        app: &&'env S,
        timer: &Timer<'d>,
        mode: &mut M,
        report: &mut P,
        limits: server::Config,
    ) -> (
        ControlFlow<numbers::ErrorCode>,
        ControlTurn<crate::conn::DataBlock>,
    )
    where
        'd: 'env,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        C::SeedError: Into<BranchError<C::InitError, C::JoinError>>,
        Q::Head: request::Read<Q>,
        G: guard::Guard<S>,
        Self::Incoming: OutputLayout<'d, HeadTag = Tag, BodyTag = Tag, BodyState = State>,
        Flat: task::Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy + selected::Variant<Flat, Value = selected::Future<Case, Future, Id<'d>>>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        let mut input = match unsafe {
            seed_request::<Self::Incoming, Q, C, G, S, Tag, O, F, conn::Id<'d, ID>, M, P, true>(
                input, method, *app, ids, recv, status, ledger, carrier, owner, limits, mode,
                report,
            )
        } {
            Ok(Some(input)) => input,
            Ok(None) => return (ControlFlow::Continue(()), ControlTurn::idle()),
            Err(code) => return (ControlFlow::Break(code), ControlTurn::idle()),
        };
        let metadata = input.as_mut_ptr();
        let pointer =
            unsafe { (*metadata.as_ptr()).as_mut_ptr() }
                .cast::<Product<'d, Tag, Q, admit::Finished>>();
        let value = unsafe { input.project(pointer) };
        let row = unsafe { metadata.as_ptr().read() };
        let turn = unsafe {
            Self::finished::<Q, C, Tag, O, Flat, Case, Future, S, K, F, M, TOTAL, INDEX, QUOTA, true>(
                row, value, ledger, budget, carrier, owner, parent, registry, index, tasks, quotas,
                tag, maker, app, timer, mode,
            )
        };
        (ControlFlow::Continue(()), turn)
    }
}

/// # Safety
/// The case matches the original selected task product and its request phase.
pub unsafe trait Queued<'d, ID: Identity + 'd, R: Worker<'d, ID>>:
    task::Storage<'d> + BodyResume<'d, ID>
{
    fn poll<'plane, 'call, 'turn, 'row, M, P, F>(
        selected: Lease<
            selected::State<'plane, 'd, Self, Target<'d, ID>, Target<'d, ID>>,
            lease::Open,
        >,
        cx: Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        quotas: &mut Self::Quotas,
        requests: &mut Requests<'d, R, 9>,
        table: &mut registry::Table,
        index: &mut direct::Table<stream::Key, R::Task>,
        limits: &server::Config,
        native: &mut Completion<'row, 'd, ID, R, M, P, F>,
        sent: &mut bool,
    ) -> (Flow, ControlTurn<crate::conn::DataBlock>)
    where
        'd: 'call,
        'turn: 'call,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy;

    /// # Safety
    /// Entry and row name the same published Head. The exclusive native
    /// connection retains its idle-header admission through consumption.
    unsafe fn consume_head<'slot, 'reg, 'row, M, P, F>(
        entry: schedule::Entry<'slot, 'd, Self, Target<'d, ID>, Target<'d, ID>>,
        binding: registry::Entry<'reg, R::Task>,
        row: entry::raw::Slot<'row, stream::Key, R::Incoming, 9, true>,
        quotas: &mut Self::Quotas,
        native: &mut Completion<'_, 'd, ID, R, M, P, F>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        'd: 'row,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy;
}

/// # Safety
/// Only the held Body selected by the original committed stream may resume.
pub unsafe trait BodyResume<'d, ID: Identity + 'd>: Sized {
    /// # Safety
    /// The original Streaming output owns this task's held Body permission.
    unsafe fn resume(entry: schedule::Entry<'_, 'd, Self, Target<'d, ID>, Target<'d, ID>>);
}
type Connection<'d, F, E = event::Retirement> = machine::Connection<
    'd,
    crate::ServerRole,
    F,
    Shared<resident::State<'d>>,
    rules::RejectPush,
    E,
>;

pub struct Requests<'d, R: RequestTypes<'d>, const N: usize> {
    pub(in crate::server) requests:
        Runtime<stream::Key, <R as RequestTypes<'d>>::Incoming, crate::conn::DataBlock, N>,
    pub(in crate::server) body_credit: credit::raw::Account,
}

impl<'d, R: RequestTypes<'d>, const N: usize> Requests<'d, R, N> {
    /// # Safety
    /// These original sibling stores stay together for every credited row.
    pub unsafe fn parts(
        &mut self,
    ) -> (
        &mut Runtime<stream::Key, R::Incoming, crate::conn::DataBlock, N>,
        &mut credit::raw::Account,
    ) {
        (&mut self.requests, &mut self.body_credit)
    }

    pub(in crate::server) fn receive<F, E, C: Copy, M, P, B, const DATA: usize>(
        selected: Entry<'_, stream::Key, R::Incoming, N>,
        account: &mut credit::raw::Account,
        conn: &mut Connection<'d, F, E>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        owner: C,
        bindings: &mut B,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
        B: RowSelect<'d, R, F, E, C, M, P, N>,
    {
        account.scope(|mut ledger| {
            let mut selected = mem::ManuallyDrop::new(selected);
            let input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let mut protocol = unsafe { ledger.bind_mut(&mut *conn) };
            bindings.data(
                input,
                &mut ledger,
                unsafe { protocol.as_mut_ptr().as_mut() },
                data,
                boundary,
                owner,
                limits,
                mode,
                report,
            )
        })
    }

    pub(in crate::server) fn pump<F, E, C: Copy, M, P, B, const ROUND: bool>(
        &mut self,
        conn: &mut Connection<'d, F, E>,
        owner: C,
        bindings: &mut B,
        limits: server::Config,
        work: Work<'_, 'd>,
        mode: &mut M,
        report: &mut P,
    ) -> Report
    where
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
        B: RowSelect<'d, R, F, E, C, M, P, N>,
    {
        let mut round = self.requests.round::<ROUND>();
        while let Some((entry, advance)) = round.next() {
            if conn.queued() >= limits.max_outbound_bytes {
                break;
            }
            let Some(_permit) = work.permit() else {
                break;
            };
            let turn = self.body_credit.scope(|mut ledger| {
                let mut entry = mem::ManuallyDrop::new(entry);
                let input = unsafe { ledger.bind_mut(&mut *entry).into_slot() };
                let mut protocol = unsafe { ledger.bind_mut(&mut *conn) };
                unsafe {
                    bindings.select::<_, 0>(
                        input,
                        &mut ledger,
                        protocol.as_mut_ptr().as_mut(),
                        owner,
                        limits,
                        mode,
                        report,
                    )
                }
            });
            advance.account(turn);
        }
        round.finish().1
    }

    pub(in crate::server) fn flow_wakes<F: rules::Policy, E: event::Evidence>(
        &mut self,
        conn: &mut Connection<'d, F, E>,
    ) {
        while let Some(wake) = conn.poll_wake() {
            self.requests.wake(wake);
        }
    }
}

impl<'d, R: RequestTypes<'d>> Requests<'d, R, 9> {
    pub(in crate::server::task) fn lane<F, E, C: Copy, M, P, B, const LANE: usize>(
        &mut self,
        conn: &mut Connection<'d, F, E>,
        owner: C,
        bindings: &mut B,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) where
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
        B: RowSelect<'d, R, F, E, C, M, P, 9>,
    {
        let Some(selected) = self.requests.front(Index::<9>::at::<LANE>()) else {
            return;
        };
        let turn = self.body_credit.scope(|mut ledger| {
            let mut selected = mem::ManuallyDrop::new(selected);
            let input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let mut protocol = unsafe { ledger.bind_mut(&mut *conn) };
            unsafe {
                bindings.select::<_, LANE>(
                    input,
                    &mut ledger,
                    protocol.as_mut_ptr().as_mut(),
                    owner,
                    limits,
                    mode,
                    report,
                )
            }
        });
        self.requests.account(turn);
    }

    pub(in crate::server) fn can_admit<F: rules::Policy>(
        &self,
        conn: &mut Connection<'d, F, event::Retirement>,
        maximum: usize,
    ) -> bool {
        !self.requests.is_vacant(Index::<9>::at::<8>())
            && conn.queued() < maximum
            && conn.streams().headers().is_ready()
    }

    pub(in crate::server) fn retire<C: Copy, F, M>(
        &mut self,
        conn: &mut Connection<'d, F, event::Retirement>,
        owner: C,
        key: stream::Key,
        mode: &mut M,
        code: numbers::ErrorCode,
    ) where
        F: rules::Policy,
        M: life::Mode<C, stream::Key>,
    {
        use crate::server::response;

        match self.requests.entry(key) {
            Some(entry) => unsafe {
                response::raw::entry::<_, _, _, _, 9, true, false>(
                    entry.into_inner(),
                    &mut self.body_credit,
                    conn,
                    owner,
                    key,
                    mode,
                    code,
                )
            },
            None => {
                response::raw::retire::<_, _, _, _, true, false>(conn, owner, key, mode, code);
            }
        }
    }

    pub fn reset<ID, F, M>(
        &mut self,
        router: Pin<&mut R>,
        conn: &mut Connection<'d, F, event::Retirement>,
        tasks: &mut registry::Table,
        index: &mut direct::Table<stream::Key, <R as Worker<'d, ID>>::Task>,
        owner: conn::Id<'d, ID>,
        key: stream::Key,
        code: numbers::ErrorCode,
        mode: &mut M,
    ) where
        ID: Identity + 'd,
        R: Worker<'d, ID>,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        self.retire(conn, owner, key, mode, code);
        Self::cancel(router, tasks, index, owner, key, mode);
    }

    pub fn released<ID, F, M>(
        router: Pin<&mut R>,
        conn: &mut Connection<'d, F, event::Retirement>,
        tasks: &mut registry::Table,
        index: &mut direct::Table<stream::Key, <R as Worker<'d, ID>>::Task>,
        owner: conn::Id<'d, ID>,
        key: stream::Key,
        code: numbers::ErrorCode,
        mode: &mut M,
    ) where
        ID: Identity + 'd,
        R: Worker<'d, ID>,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        use crate::server::response;

        response::raw::retire::<_, _, _, _, true, false>(conn, owner, key, mode, code);
        Self::cancel(router, tasks, index, owner, key, mode);
    }

    fn cancel<ID, M>(
        mut router: Pin<&mut R>,
        tasks: &mut registry::Table,
        index: &mut direct::Table<stream::Key, <R as Worker<'d, ID>>::Task>,
        owner: conn::Id<'d, ID>,
        key: stream::Key,
        mode: &mut M,
    ) where
        ID: Identity + 'd,
        R: Worker<'d, ID>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        let call = exchange::Id::new(owner, key);
        if let Some(task) = tasks.take_stream(index, key) {
            R::cancel(router.as_mut(), task, call, mode);
        }
        call.retire(mode, life::Outcome::Rejected);
    }

    pub fn reject_head<ID, Tag: Copy, F, M>(
        &mut self,
        router: Pin<&mut R>,
        conn: &mut Connection<'d, F, event::Retirement>,
        tasks: &mut registry::Table,
        index: &mut direct::Table<stream::Key, <R as Worker<'d, ID>>::Task>,
        owner: conn::Id<'d, ID>,
        key: stream::Key,
        boundary: Boundary,
        code: Code,
        tag: Tag,
        limits: server::Config,
        mode: &mut M,
    ) where
        ID: Identity + 'd,
        R: Worker<'d, ID>,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(exchange::Id::new(owner, key)));
        }
        if let Err(code) = unsafe {
            queue_status::<_, Tag, conn::Id<'d, ID>, _, _, _, 9, true>(
                &mut self.requests,
                conn,
                key,
                limits.max_outbound_bytes,
                code,
                tag,
                mode,
            )
        } {
            self.reset(router, conn, tasks, index, owner, key, code, mode);
        }
    }

    pub(in crate::server) fn wakes<ID: Identity + 'd, A, G>(
        &mut self,
        conn: &mut Connection<'d, A::Fields>,
        parent: ready::Target<'d>,
        state: &mut A::State,
    ) where
        R: Cases<'d, ID>,
        A: Select<'d, R, G>,
    {
        if !A::ENABLED {
            return;
        }
        while let Some(wake) = conn.poll_wake() {
            A::wake(state, &mut self.requests, wake, parent);
        }
    }

    pub(in crate::server) fn batch<ID, M, A, G, P>(
        &mut self,
        mut router: Pin<&mut R>,
        conn: &mut Connection<'d, A::Fields>,
        tasks: &mut registry::Table,
        index: &mut direct::Table<stream::Key, <R as Worker<'d, ID>>::Task>,
        mode: &mut M,
        limits: server::Config,
        turn: &mut Turn<'_, '_, 'd, conn::Id<'d, ID>>,
        report: &mut P,
    ) -> Progress
    where
        ID: Identity + 'd,
        R: Cases<'d, ID>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        A: Select<'d, R, G>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        let work = turn.work();
        let (progress, emitted) = {
            let mut dispatch = Completion {
                connection: turn.owner(),
                carrier: conn,
                mode,
                report,
                application: PhantomData::<*const R>,
            };
            R::drive_tasks(
                router.as_mut(),
                &mut dispatch,
                self,
                tasks,
                index,
                &limits,
                work,
                turn.driver(),
            )
        };
        if emitted {
            if !A::ENABLED {
                self.flow_wakes(conn);
            }
            let mut bindings = (router, tasks, index, turn.wake());
            self.pump::<_, _, _, _, _, _, true>(
                conn,
                turn.owner(),
                &mut bindings,
                limits,
                work,
                mode,
                report,
            );
        }
        progress
    }
}

type Selected<'value, 'row, I, O, const N: usize> =
    credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, N>>, O>;

pub(in crate::server) unsafe trait RowSelect<'d, R, F, E, C: Copy, M, P, const N: usize>
where
    R: RequestTypes<'d>,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<C, stream::Key, Observer: Transitions>,
{
    fn data<O: credit::Origin, const DATA: usize>(
        &mut self,
        input: Selected<'_, '_, R::Incoming, O, N>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        conn: &mut Connection<'d, F, E>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        owner: C,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>;

    unsafe fn select<O: credit::Origin, const LANE: usize>(
        &mut self,
        input: Selected<'_, '_, R::Incoming, O, N>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        conn: &mut Connection<'d, F, E>,
        owner: C,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>;
}

unsafe impl<'d, R, E, C: Copy, P> RowSelect<'d, R, R::Plan, E, C, mode::Disabled, P, 7> for &R
where
    R: SyncCases<'d>,
    E: event::Evidence,
    P: Diagnostic<Infallible, C>,
{
    fn data<O: credit::Origin, const DATA: usize>(
        &mut self,
        input: Selected<'_, '_, R::Incoming, O, 7>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        conn: &mut Connection<'d, R::Plan, E>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        _: C,
        limits: server::Config,
        _: &mut mode::Disabled,
        _: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock> {
        R::data(self, input, ledger, conn, data, boundary, limits)
    }

    unsafe fn select<O: credit::Origin, const LANE: usize>(
        &mut self,
        input: Selected<'_, '_, R::Incoming, O, 7>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        conn: &mut Connection<'d, R::Plan, E>,
        owner: C,
        limits: server::Config,
        _: &mut mode::Disabled,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock> {
        unsafe { R::select(self, input, ledger, conn, owner, limits, report) }
    }
}

unsafe impl<'d, ID, R, F, M, P> RowSelect<'d, R, F, event::Retirement, conn::Id<'d, ID>, M, P, 9>
    for (
        Pin<&mut R>,
        &mut registry::Table,
        &mut direct::Table<stream::Key, <R as Worker<'d, ID>>::Task>,
        ready::Target<'d>,
    )
where
    ID: Identity + 'd,
    R: Cases<'d, ID>,
    F: rules::Policy,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
{
    fn data<O: credit::Origin, const DATA: usize>(
        &mut self,
        input: Selected<'_, '_, R::Incoming, O, 9>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        conn: &mut Connection<'d, F, event::Retirement>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        owner: conn::Id<'d, ID>,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock> {
        R::data(
            self.0.as_mut(),
            input,
            ledger,
            conn,
            data,
            boundary,
            owner,
            self.3,
            self.1,
            self.2,
            limits,
            mode,
            report,
        )
    }

    unsafe fn select<O: credit::Origin, const LANE: usize>(
        &mut self,
        input: Selected<'_, '_, R::Incoming, O, 9>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        conn: &mut Connection<'d, F, event::Retirement>,
        owner: conn::Id<'d, ID>,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock> {
        unsafe {
            R::select::<O, F, M, P, LANE>(
                self.0.as_mut(),
                input,
                ledger,
                conn,
                owner,
                self.3,
                self.1,
                self.2,
                limits,
                mode,
                report,
            )
        }
    }
}

impl<'d, R: RequestTypes<'d>> Requests<'d, R, 7> {
    pub(in crate::server) unsafe fn close<F: rules::Policy, E: event::Evidence>(
        selected: Entry<'_, stream::Key, R::Incoming, 7>,
        account: &mut credit::raw::Account,
        conn: &mut Connection<'d, F, E>,
    ) -> Result<(), payload::Error> {
        let mut selected = mem::ManuallyDrop::new(selected);
        account.scope(|mut ledger| {
            let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let mut metadata = input.as_mut_ptr();
            let entry = unsafe { metadata.as_mut() };
            let key = entry.key();
            let pointer = NonNull::from(entry.get_mut());
            let value = unsafe { input.project(pointer) };
            let vacant = unsafe { metadata.as_ptr().read() }.into_uninit();
            let result = R::Incoming::reset::<_, _, _, _, _, false, false>(
                value,
                &mut ledger,
                conn,
                (),
                key,
                &mut mode::Disabled,
                numbers::ErrorCode::NoError,
            );
            drop(vacant);
            result
        })
    }

    pub(in crate::server) fn reset_sync<F: rules::Policy, E: event::Evidence>(
        &mut self,
        conn: &mut Connection<'d, F, E>,
        key: stream::Key,
        error: numbers::ErrorCode,
    ) {
        let error = if let Some(entry) = self.requests.entry(key) {
            match unsafe { Self::close(entry.into_inner(), &mut self.body_credit, conn) } {
                Ok(()) => error,
                Err(error) => error.code(),
            }
        } else {
            error
        };
        conn.streams().cancel(key, error);
    }

    pub unsafe fn status_sync<Tag: Copy, F: rules::Policy, E: event::Evidence>(
        &mut self,
        conn: &mut Connection<'d, F, E>,
        key: stream::Key,
        status: Code,
        tag: Tag,
        limits: server::Config,
    ) {
        if let Err(code) = unsafe {
            queue_status::<_, Tag, (), _, _, _, 7, false>(
                &mut self.requests,
                conn,
                key,
                limits.max_outbound_bytes,
                status,
                tag,
                &mut mode::Disabled,
            )
        } {
            self.reset_sync(conn, key, code);
        }
    }
}

type RequestHead<Q> = <<Q as route::Schema>::Head as request::Projection<Q>>::Data<storage::Bytes>;

type ParsedHead<Q> =
    request::raw::Parsed<request::Head<storage::Bytes, <Q as route::Schema>::Frame>, Q>;
type Product<'d, Tag, Q, Phase> = incoming::raw::Buffered<
    Tag,
    <Q as route::Own<'d, Infallible, Infallible>>::Fields,
    flow::raw::Receiver<
        'd,
        <Q as route::Own<'d, Infallible, Infallible>>::Codec,
        Infallible,
        Infallible,
        Phase,
    >,
    Id<'d>,
>;

/// These are the original storage and quota loans for a response's optional Stream.
/// No reservation exists until Response::consume supplies Some(stream).
pub struct Streams<'slot, 'brand, 'd, F, ID: Identity + 'd, Case, const N: usize> {
    pub scope: scope::Scope<'brand, Pin<&'slot mut schedule::Storage<'d, F, ID, Target<'d, ID>>>>,
    pub table: &'slot mut registry::Table,
    pub index: &'slot mut direct::Table<stream::Key, schedule::Id<'brand, 'd, ID>>,
    pub quota: [&'slot mut u32; N],
    pub connection: conn::Id<'d, ID>,
    pub key: stream::Key,
    pub parent: wake::RootWaker<'d>,
    pub tag: Case,
}

impl<'slot, 'brand, 'd, F, ID, Case, S, const N: usize> StreamSlot<S>
    for Streams<'slot, 'brand, 'd, F, ID, Case, N>
where
    ID: Identity + 'd,
    Case: selected::Variant<F, Value = Body<Case, S>>,
{
    type Owner = Result<
        Option<(
            schedule::Entry<'slot, 'd, F, Target<'d, ID>, Target<'d, ID>, Case>,
            registry::Entry<'slot, schedule::Id<'brand, 'd, ID>>,
            [&'slot mut u32; N],
        )>,
        numbers::ErrorCode,
    >;

    fn insert(self, source: Option<S>) -> Self::Owner {
        const {
            assert!(N <= 1);
        }
        let Some(source) = source else {
            return Ok(None);
        };
        let binding = match self.table.vacant(self.index, self.key) {
            Ok(binding) => binding,
            Err(error) => {
                drop(source);
                return Err(error.code());
            }
        };
        let mut quota = self.quota;
        if quota.first().is_some_and(|left| **left == 0) {
            drop(source);
            drop(binding);
            return Err(numbers::ErrorCode::RefusedStream);
        }
        let admitted = match self
            .scope
            .into_admission(owner::Owner::from(self.connection), self.parent)
        {
            Ok(admitted) => admitted,
            Err(error) => {
                drop(source);
                drop(binding);
                return Err(ErrorCode::from(task::Error::Admission(error).rejection()));
            }
        };
        let target = binding.target();
        let (id, state) = admitted.install::<Case>(
            Body {
                tag: self.tag,
                held: true,
                stream: source,
            },
            target,
        );
        for left in &mut quota {
            **left -= 1;
        }
        let binding = binding.insert(id);
        let state = state.idle();
        Ok(Some((state, binding, quota)))
    }
}
pub trait Inputs<'d>: Sized {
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

    unsafe fn pending<'row, Tag: Copy, H, C: Copy, F, M, const DATA: usize, const FINISHED: bool>(
        mut row: entry::raw::Slot<'row, stream::Key, Self, 9, true>,
        done_tag: Tag,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        carrier: &mut Connection<'d, F>,
        owner: C,
        mode: &mut M,
    ) where
        F: rules::Policy,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
    {
        const {
            assert!(DATA <= 1);
        }
        let key = row.key();
        let call = identify(owner, key);
        if DATA != 0 {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::BodyProgress);
            }
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
        }
        let result = 'applied: {
            if FINISHED {
                for data in data {
                    data.discard();
                }
                break 'applied if DATA != 0 {
                    Err(numbers::ErrorCode::ProtocolError)
                } else {
                    Ok(())
                };
            }
            let product = unsafe {
                &mut *row
                    .as_mut_ptr()
                    .cast::<response::raw::Duplex<'d, Tag, H, event::Buf<'d>>>()
                    .as_ptr()
            };
            for data in data {
                if let Err(error) = unsafe { data.try_append(&mut product.body) } {
                    let (data, error) = error.into_parts();
                    M::diagnostic(mode, &error);
                    data.discard();
                    break 'applied Err(payload::Error::Segments(error).code());
                }
            }
            if matches!(boundary, Boundary::End) {
                product.tag = done_tag;
            }
            Ok(())
        };
        match result {
            Ok(()) => drop(row),
            Err(code) => {
                let mut vacant = row.into_uninit();
                unsafe {
                    vacant
                        .as_mut_ptr()
                        .cast::<response::raw::Duplex<'d, Tag, H, event::Buf<'d>>>()
                        .as_ptr()
                        .drop_in_place()
                };
                response::raw::retire::<_, _, _, _, true, false>(carrier, owner, key, mode, code);
                drop(vacant);
                call.retire(mode, life::Outcome::Rejected);
            }
        }
    }

    /// # Safety
    /// This is the selected live Duplex output and its original held stream.
    unsafe fn duplex<'row, D, Tag: Copy, C: Copy, F, M, const DATA: usize, const HEAD: bool>(
        mut row: entry::raw::Slot<'row, stream::Key, Self, 9, true>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        carrier: &mut Connection<'d, F>,
        owner: C,
        mode: &mut M,
    ) where
        D: duplex::Session<'d>,
        F: rules::Policy,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
    {
        use duplex::input::PushError;
        const {
            assert!(DATA <= 1);
        }
        let key = row.key();
        let call = identify(owner, key);
        if DATA != 0 {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::BodyProgress);
            }
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
        }
        let applied = 'applied: {
            let duplex = &mut unsafe {
                &mut *row
                    .as_mut_ptr()
                    .cast::<response::raw::DuplexState<Tag, input::Input<'d, D>>>()
                    .as_ptr()
            }
            .input;
            for data in data {
                if let Err(error) = duplex.push(data, boundary) {
                    let code = match error {
                        PushError::Buffer(rejected) => {
                            let (data, error) = rejected.into_parts();
                            data.discard();
                            error.code()
                        }
                        PushError::Finished(data) => {
                            data.discard();
                            numbers::ErrorCode::ProtocolError
                        }
                        PushError::Finish { input: data, error } => {
                            data.discard();
                            input::finish_error(error)
                        }
                    };
                    break 'applied Err(code);
                }
            }
            if DATA == 0 {
                if let Err(error) = duplex.finish() {
                    break 'applied Err(input::finish_error(error));
                }
            }
            Ok(())
        };
        match applied {
            Ok(()) => {
                if !HEAD {
                    let lane = Index::<9>::at::<1>();
                    if row.lane() != Some(lane) {
                        row.move_to_back(lane);
                    }
                }
            }
            Err(code) => {
                let mut vacant = row.into_uninit();
                response::raw::retire::<_, _, _, _, true, false>(carrier, owner, key, mode, code);
                if HEAD {
                    let _ = carrier.streams().headers().discard(key);
                }
                unsafe {
                    vacant
                        .as_mut_ptr()
                        .cast::<response::raw::DuplexState<Tag, input::Input<'d, D>>>()
                        .as_ptr()
                        .drop_in_place();
                    carrier.streams().unhold(key);
                }
                drop(vacant);
                call.retire(mode, life::Outcome::Rejected);
            }
        }
    }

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
        limits: server::Config,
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
        const {
            assert!(DATA <= 1 && READY <= 1);
            assert!(
                size_of::<Self>()
                    >= size_of::<
                        incoming::raw::Buffered<
                            Tag,
                            H,
                            flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
                            Prefix,
                        >,
                    >()
            );
            assert!(
                align_of::<Self>()
                    >= align_of::<
                        incoming::raw::Buffered<
                            Tag,
                            H,
                            flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
                            Prefix,
                        >,
                    >()
            );
            assert!(
                offset_of!(incoming::raw::Buffered<Tag,H,flow::raw::Receiver<'d,C,Infallible,Infallible>,Prefix>,body)
                    == offset_of!(incoming::raw::Buffered<Tag,H,flow::raw::Receiver<'d,C,Infallible,Infallible,admit::Buffered>,Prefix>,body)
            );
            assert!(
                READY == 0
                    || offset_of!(incoming::raw::Buffered<Tag,H,flow::raw::Receiver<'d,C,Infallible,Infallible,admit::Buffered>,Prefix>,body)
                        == offset_of!(incoming::raw::Buffered<Tag,H,flow::raw::Receiver<'d,C,Infallible,Infallible,admit::Buffered,C::Parts>,Prefix>,body)
            );
        }
        let original = selected.as_mut_ptr();
        let pointer = unsafe { (*original.as_ptr()).as_mut_ptr() }.cast::<incoming::raw::Buffered<
            Tag,
            H,
            flow::raw::Receiver<'d, C, Infallible, Infallible>,
            Prefix,
        >>();
        let mut input = unsafe { selected.project(pointer) };
        let mut metadata = unsafe { original.as_ptr().read() };
        let selected = input.as_mut_ptr();
        // SAFETY: This address belongs to the complete original row, not the narrower loan.
        let storage = metadata.as_mut_ptr();
        let finished = storage
            .cast::<incoming::raw::Buffered<
                Tag,
                H,
                flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
                Prefix,
            >>()
            .as_ptr();
        let dest = unsafe { ptr::addr_of_mut!((*finished).body) };
        let key = metadata.key();
        let call = exchange::Id::new(owner, key);
        let mut receiver = unsafe {
            input
                .into_uninit()
                .project(NonNull::new_unchecked(ptr::addr_of_mut!(
                    (*selected.as_ptr()).body
                )))
        };
        // SAFETY: Only the disjoint initialized fields remain borrowed after disarming the product.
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
                drop(head.into_uninit());
                drop(prefix.into_uninit());
                drop(unsafe { metadata.assume_init() });
                return;
            }
            drop(receiver.into_uninit());
            let previous = storage
                .cast::<incoming::raw::Buffered<
                    Tag,
                    H,
                    flow::raw::Receiver<'d, C, Infallible, Infallible>,
                    Prefix,
                >>()
                .as_ptr();
            let pointer = unsafe { ptr::addr_of_mut!((*previous).body) };
            let body = match unsafe { flow::raw::Receiver::into_body_at(pointer) } {
                Ok(()) => unsafe { ledger.bind_mut(&mut *dest).into_slot() },
                Err(error) => {
                    let receiver = unsafe { ledger.bind_mut(&mut *pointer).into_slot() };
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
                drop(head.into_uninit());
                drop(prefix.into_uninit());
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
            drop(head.into_uninit());
            drop(prefix.into_uninit());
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
        drop(prefix);
        drop(head);
        let release = receiver.release();
        let code = match release.try_abandon(ledger, &mut mode.body(call)) {
            Ok(()) => code,
            Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
        };
        drop(vacant);
        if TASK {
            reject::<_, _, _, _, true>(carrier, call, code, mode);
        } else {
            carrier.streams().cancel(key, code);
        }
    }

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
            reject::<_, _, _, _, true>(carrier, call, code, mode);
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

    unsafe fn ready<B, O, F, E, const DATA: usize>(
        mut input: credit::raw::Loan<slot::Occupied<'_, Entry<'_, stream::Key, Self>>, O>,
        data: [event::raw::DataPayload<'d>; DATA],
        carrier: &mut Connection<'d, F, E>,
    ) where
        O: credit::Origin,
        F: rules::Policy,
        E: event::Evidence,
    {
        const {
            assert!(DATA <= 1);
        }
        for data in data {
            data.discard();
        }
        if DATA == 0 {
            drop(input.into_uninit());
            return;
        }
        let key = input.key();
        let original = input.as_mut_ptr();
        let pointer = unsafe { (*original.as_ptr()).as_mut_ptr() }.cast::<B>();
        let input = unsafe { input.project(pointer) };
        let row = unsafe { original.as_ptr().read() };
        let vacant = row.into_uninit();
        drop(input);
        drop(vacant);
        carrier
            .streams()
            .cancel(key, numbers::ErrorCode::ProtocolError);
    }

    /// # Safety
    /// The selected Buffered<Tag,RequestHead<Q>,Body<Parts>,Prefix> has a unit Sync prefix or disjoint uninitialized TASK Head.
    /// The caller retains the original pump output admission and Work permit through this loan.
    unsafe fn respond<
        Tag: Copy,
        Prefix,
        Q,
        C,
        Route,
        S,
        O,
        F,
        E,
        Owner: Copy,
        M,
        P,
        A,
        const N: usize,
        const TASK: bool,
    >(
        input: credit::raw::Loan<slot::Occupied<'_, Entry<'_, stream::Key, Self, N>>, O>,
        carrier: &mut Connection<'d, F, E>,
        owner: Owner,
        app: &S,
        storage: A,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        Self: OutputLayout<'d>,
        Q: route::Schema<Body = C>,
        C: flow::raw::Buffer<'d>,
        O: credit::Origin,
        Route: manifold::Route<S, Request = Q>,
        for<'v> Q: route::Project<
                'd,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        for<'v> Route: manifold::Invoke<
                'd,
                S,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Diagnostics<Owner, M, E, TASK>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: Stored<'d, Owner>,
    {
        let mut backing = mem::ManuallyDrop::new(input.into_uninit());
        let mut row = unsafe { backing.as_mut_ptr().as_mut().assume_init_read() };
        if !carrier.streams().headers().is_ready() {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        }
        let pointer = row.as_mut_ptr().cast::<incoming::raw::Buffered<
            Tag,
            RequestHead<Q>,
            flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered, C::Parts>,
            Prefix,
        >>();
        let body = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*pointer.as_ptr()).body).cast::<mem::MaybeUninit<
                    flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered, C::Parts>,
                >>(),
            )
            .assume_init()
        };
        let head = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*pointer.as_ptr()).head)
                    .cast::<mem::MaybeUninit<RequestHead<Q>>>(),
            )
            .assume_init()
        };
        if TASK {
            unsafe {
                complete_buffered::<Self, Q, C, Route, S, _, F, E, Owner, M, P, A, N, true, TASK>(
                    row, head, body, carrier, owner, app, storage, mode, report,
                )
            }
        } else {
            let head = head.into_inner();
            unsafe {
                complete_buffered::<Self, Q, C, Route, S, _, F, E, Owner, M, P, A, N, true, TASK>(
                    row, head, body, carrier, owner, app, storage, mode, report,
                )
            }
        }
    }

    unsafe fn start<
        'turn,
        Tag: Copy,
        Prefix,
        Q,
        C,
        Route,
        S,
        F,
        E,
        Owner: Copy,
        M,
        P,
        A,
        const N: usize,
        const TASK: bool,
    >(
        requests: &mut Runtime<stream::Key, Self, crate::conn::DataBlock, N>,
        account: &mut credit::raw::Account,
        key: stream::Key,
        head: RequestHead<Q>,
        length: Option<usize>,
        max_body: usize,
        boundary: Boundary,
        [open_tag, ready]: [Tag; 2],
        work: Work<'turn, 'd>,
        limits: server::Config,
        carrier: &mut Connection<'d, F, E>,
        owner: Owner,
        app: &S,
        storage: A,
        mode: &mut M,
        report: &mut P,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        Self: OutputLayout<'d>,
        Q: route::Schema<Body = C>,
        C: flow::raw::Buffer<'d>,
        Route: manifold::Route<S, Request = Q>,
        for<'v> Q: route::Project<
                'd,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        for<'v> Route: manifold::Invoke<
                'd,
                S,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Diagnostics<Owner, M, E, TASK>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: Stored<'d, Owner>,
    {
        let run = if requests.is_empty() {
            work.lease()
        } else {
            None
        };
        account.scope(|mut ledger| {
            let selected = {
                let requests: &mut Records<stream::Key, Self, N> = requests;
                requests.try_vacant(key, ())
            };
            let mut selected = mem::ManuallyDrop::new(selected);
            let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let call = identify(owner, key);
            let start = match admit::Plan::new(
                <C as flow::raw::Buffer<'d>>::INTAKE.retention(),
                max_body,
                admit::Length::from_option(length),
            )
            .try_start(limits.max_request_body_bytes, boundary)
            {
                Ok(start) => start,
                Err(error) => {
                    if TASK {
                        if matches!(boundary, Boundary::End) {
                            mode.observe(life::Event::InputFinished(call));
                        }
                        drop(head);
                        drop(input);
                    } else {
                        drop(input);
                        drop(head);
                    }
                    return Ok(ControlFlow::Break(payload::Error::Body(error).code()));
                }
            };
            if TASK {
                mode.observe(life::Event::HeadAdmitted(call));
                if matches!(boundary, Boundary::End) {
                    mode.observe(life::Event::InputFinished(call));
                }
            }
            let mut row = match unsafe { input.as_mut_ptr().as_ptr().read() } {
                Ok((row, ())) => row,
                Err(error) => {
                    drop(input.into_uninit());
                    drop(head);
                    return if TASK {
                        Err(Error::Incoming(error))
                    } else {
                        Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm))
                    };
                }
            };
            let pointer = row.as_mut_ptr().cast::<mem::MaybeUninit<Self>>();
            let vacant = unsafe { input.vacate(pointer) };
            let turn = unsafe {
                start_buffered::<Self, Tag, Prefix, Q, C, Route, S, F, E, _, Owner, M, P, A, N, TASK>(
                    row,
                    vacant,
                    head,
                    start,
                    [open_tag, ready],
                    &mut ledger,
                    run,
                    limits,
                    carrier,
                    owner,
                    app,
                    storage,
                    mode,
                    report,
                )
            };
            requests.account(turn);
            Ok(ControlFlow::Continue(()))
        })
    }

    unsafe fn guarded<
        'turn,
        Tag: Copy,
        Prefix,
        Q,
        C,
        Route,
        G,
        S,
        F,
        E,
        Owner: Copy,
        M,
        P,
        A,
        const N: usize,
        const TASK: bool,
    >(
        requests: &mut Runtime<stream::Key, Self, crate::conn::DataBlock, N>,
        account: &mut credit::raw::Account,
        key: stream::Key,
        head: ParsedHead<Q>,
        method: &Method,
        length: Option<usize>,
        max_body: usize,
        boundary: Boundary,
        [open_tag, ready]: [Tag; 2],
        [hold_tag, stop_tag]: [Tag; 2],
        work: Work<'turn, 'd>,
        limits: server::Config,
        carrier: &mut Connection<'d, F, E>,
        owner: Owner,
        app: &S,
        storage: A,
        mode: &mut M,
        report: &mut P,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        Self: OutputLayout<'d>,
        Q: route::Schema<Body = C>,
        C: flow::raw::Buffer<'d>,
        Route: manifold::Route<S, Request = Q>,
        for<'v> Q: route::Project<
                'd,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        for<'v> Route: manifold::Invoke<
                'd,
                S,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Diagnostics<Owner, M, E, TASK>,
        G: guard::Guard<S>,
        Q::Head: request::Read<Q>,
        A: StreamSlot<Route::Stream<'d>>,
        A::Owner: Stored<'d, Owner>,
    {
        let run = if requests.is_empty() {
            work.lease()
        } else {
            None
        };
        account.scope(|mut ledger| {
            let selected = {
                let requests: &mut Records<stream::Key, Self, N> = requests;
                requests.try_vacant(key, ())
            };
            let mut selected = mem::ManuallyDrop::new(selected);
            let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let call = identify(owner, key);
            let start = match admit::Plan::new(
                <C as flow::raw::Buffer<'d>>::INTAKE.retention(),
                max_body,
                admit::Length::from_option(length),
            )
            .try_start(limits.max_request_body_bytes, boundary)
            {
                Ok(start) => start,
                Err(error) => {
                    if TASK && matches!(boundary, Boundary::End) {
                        mode.observe(life::Event::InputFinished(call));
                    }
                    let code = payload::Error::Body(error).code();
                    if TASK {
                        drop(head);
                        drop(input);
                    } else {
                        drop(input);
                        drop(head);
                    }
                    return Ok(ControlFlow::Break(code));
                }
            };
            if TASK {
                mode.observe(life::Event::HeadAdmitted(call));
            }
            if TASK && matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
            let writable =
                carrier.queued() < limits.max_outbound_bytes && carrier.streams().headers().is_ready();
            let mut row = match unsafe { input.as_mut_ptr().as_ptr().read() } {
                Ok((row, ())) => row,
                Err(error) => {
                    drop(input.into_uninit());
                    if !TASK && writable {
                        drop(error);
                        let mut head = mem::ManuallyDrop::new(head);
                        let pointer = NonNull::from(&mut *head);
                        'checked: {
                            let borrowed = head.owner().borrow();
                            let check = guard::Head::from_parts(
                                method,
                                borrowed.form(),
                                Some(borrowed.path()),
                                borrowed.authority(),
                            );
                            let reply = match G::check::<Infallible>(check, app) {
                                ControlFlow::Continue(()) => break 'checked,
                                ControlFlow::Break(reply) => reply,
                            };
                            return Ok(unsafe {
                                denied_unretained::<_, _, _, _, Owner, M, P, TASK>(
                                    pointer, reply, carrier, key, owner, mode, report,
                                )
                            });
                        }
                        let head = mem::ManuallyDrop::into_inner(head);
                        drop(<Q::Head as request::Read<Q>>::project(head));
                        return Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm));
                    }
                    drop(head);
                    return if writable || !TASK {
                        Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm))
                    } else {
                        Err(Error::Incoming(error))
                    };
                }
            };
            let target = row.as_mut_ptr().cast::<mem::MaybeUninit<Self>>();
            let vacant = unsafe { input.vacate(target) };
            if !writable {
                unsafe {
                    initialize_buffered::<Self, Tag, ParsedHead<Q>, Prefix, C, _, N>(
                        row,
                        vacant,
                        head,
                        start,
                        [hold_tag, stop_tag],
                        if TASK {
                            Index::at::<8>()
                        } else {
                            Index::at::<4>()
                        },
                    )
                };
                return Ok(ControlFlow::Continue(()));
            }
            let (row, vacant, head) = match unsafe {
                initial_guard::<Self, Q, G, S, _, F, E, Owner, M, P, N, TASK>(
                    row,
                    vacant,
                    head,
                    method,
                    app,
                    &mut ledger,
                    carrier,
                    owner,
                    mode,
                    report,
                )
            } {
                Ok(request) => request,
                Err(control) => return Ok(control),
            };
            let turn = unsafe {
                start_buffered::<Self, Tag, Prefix, Q, C, Route, S, F, E, _, Owner, M, P, A, N, TASK>(
                    row,
                    vacant,
                    head,
                    start,
                    [open_tag, ready],
                    &mut ledger,
                    run,
                    limits,
                    carrier,
                    owner,
                    app,
                    storage,
                    mode,
                    report,
                )
            };
            requests.account(turn);
            Ok(ControlFlow::Continue(()))
        })
    }

    unsafe fn guard_open<
        'row,
        'value,
        Q,
        C,
        G,
        S,
        Tag: Copy,
        Prefix,
        O,
        F,
        E,
        Owner: Copy,
        M,
        P,
        const N: usize,
        const TASK: bool,
        const LOCAL: bool,
    >(
        selected: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, Self, N>>, O>,
        method: &Method,
        next: Tag,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F, E>,
        owner: Owner,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> ControlFlow<numbers::ErrorCode>
    where
        Self: OutputLayout<'d>,
        Q: route::Schema<Body = C>,
        Q::Head: request::Read<Q>,
        C: flow::raw::Buffer<'d>,
        G: guard::Guard<S>,
        O: credit::Origin,
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Diagnostics<Owner, M, E, TASK>,
    {
        if !TASK
            && (carrier.queued() >= limits.max_outbound_bytes
                || !carrier.streams().headers().is_ready())
        {
            let mut metadata = mem::ManuallyDrop::new(selected.into_uninit());
            let mut row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
            row.move_to_back(Index::at::<4>());
            return ControlFlow::Continue(());
        }
        let selected = match unsafe {
            guard::<
                Self,
                Q,
                flow::raw::Receiver<'d, C, Infallible, Infallible>,
                Prefix,
                Tag,
                G,
                S,
                O,
                F,
                E,
                Owner,
                M,
                P,
                N,
                TASK,
                LOCAL,
                false,
            >(selected, method, app, ledger, carrier, owner, mode, report)
        } {
            Ok(selected) => selected,
            Err(control) => return control,
        };
        let selected = unsafe {
            project_request::<
                Self,
                Q,
                flow::raw::Receiver<'d, C, Infallible, Infallible>,
                Prefix,
                Tag,
                O,
                N,
            >(selected, next)
        };
        drop(selected.into_uninit());
        ControlFlow::Continue(())
    }

    unsafe fn guard_end<'row, 'value, Q, C, G, S, Tag: Copy, O, F, Owner: Copy, M, P>(
        selected: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, Self, 9>>, O>,
        method: &Method,
        ready: Tag,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        owner: Owner,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> (
        ControlFlow<numbers::ErrorCode>,
        ControlTurn<crate::conn::DataBlock>,
    )
    where
        Self: OutputLayout<'d>,
        Q: route::Schema<Body = C>,
        Q::Head: request::Read<Q>,
        C: flow::raw::Buffer<'d>,
        G: guard::Guard<S>,
        O: credit::Origin,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<Owner, stream::Key>>,
    {
        let selected = match unsafe {
            guard::<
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

    unsafe fn guard_ready<'row, 'value, Tag: Copy, Q, C, G, Route, S, F, E, O, Owner: Copy, P>(
        selected: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, Self>>, O>,
        method: &Method,
        ready: Tag,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F, E>,
        limits: server::Config,
        app: &S,
        owner: Owner,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        Self: OutputLayout<'d>,
        Q: route::Schema<Body = C>,
        Q::Head: request::Read<Q>,
        C: flow::raw::Buffer<'d>,
        G: guard::Guard<S>,
        O: credit::Origin,
        F: rules::Policy,
        E: event::Evidence,
        P: Diagnostic<Infallible, Owner>,
        Route: manifold::Route<S, Request = Q, Kind = dispatch::Sync, Stream<'d> = dispatch::Never>,
        for<'v> Q: route::Project<
                'd,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
        for<'v> Route: manifold::Invoke<
                'd,
                S,
                &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                Infallible,
            >,
    {
        if carrier.queued() >= limits.max_outbound_bytes || !carrier.streams().headers().is_ready()
        {
            let mut metadata = mem::ManuallyDrop::new(selected.into_uninit());
            let row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        }
        let key = selected.key();
        let selected = match unsafe {
            guard::<
                Self,
                Q,
                flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
                (),
                Tag,
                G,
                S,
                O,
                F,
                E,
                Owner,
                _,
                P,
                7,
                false,
                true,
                false,
            >(
                selected,
                method,
                app,
                ledger,
                carrier,
                owner,
                &mut mode::Disabled,
                report,
            )
        } {
            Ok(selected) => selected,
            Err(control) => {
                if let ControlFlow::Break(code) = control {
                    carrier.streams().cancel(key, code);
                }
                return ControlTurn::idle();
            }
        };
        let mut selected = unsafe {
            project_request::<
                Self,
                Q,
                flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
                (),
                Tag,
                O,
                7,
            >(selected, ready)
        };
        let metadata = selected.as_mut_ptr();
        let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() }.cast::<incoming::raw::Buffered<
            Tag,
            RequestHead<Q>,
            flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
        >>();
        let body = unsafe {
            selected.project(NonNull::new_unchecked(ptr::addr_of_mut!(
                (*pointer.as_ptr()).body
            )))
        };
        let row = unsafe { metadata.as_ptr().read() };
        let body = body.admit(ledger, &mut credit::Disabled::new());
        let head = unsafe { ptr::addr_of!((*pointer.as_ptr()).head).read() };
        unsafe {
            complete_buffered::<Self, Q, C, Route, S, _, F, E, Owner, _, P, (), 7, true, false>(
                row,
                head,
                body,
                carrier,
                owner,
                app,
                (),
                &mut mode::Disabled,
                report,
            )
        }
    }

    /// # Safety
    /// head and both tags are the parser-selected Duplex schema in I.
    unsafe fn start_duplex<H, Tag: Copy, F, Owner: Copy, M>(
        requests: &mut Runtime<stream::Key, Self, crate::conn::DataBlock, 9>,
        key: stream::Key,
        head: H,
        length: Option<usize>,
        boundary: Boundary,
        tags: [Tag; 2],
        carrier: &Connection<'d, F>,
        owner: Owner,
        limits: server::Config,
        mode: &mut M,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    {
        let call = identify(owner, key);
        let requests: &mut Records<stream::Key, Self, 9> = requests;
        let selected = requests.try_vacant(key, ());
        mode.observe(life::Event::HeadAdmitted(call));
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(call));
        }
        let (row, ()) = match selected {
            Ok(row) => row,
            Err(error) => {
                drop(head);
                return Err(Error::Incoming(error));
            }
        };
        unsafe {
            initialize_duplex::<Self, H, Tag, F, Owner, M, false>(
                row, head, length, boundary, tags, carrier, limits, mode,
            );
        }
        Ok(ControlFlow::Continue(()))
    }

    /// # Safety
    /// Both guarded and projected Duplex products belong to this exact carrier.
    unsafe fn guard_duplex<Q, G, S, Tag: Copy, F, Owner: Copy, M, P>(
        requests: &mut Runtime<stream::Key, Self, crate::conn::DataBlock, 9>,
        account: &mut credit::raw::Account,
        key: stream::Key,
        head: ParsedHead<Q>,
        method: &Method,
        length: Option<usize>,
        boundary: Boundary,
        tags: [Tag; 2],
        guarded: [Tag; 2],
        app: &S,
        carrier: &mut Connection<'d, F>,
        owner: Owner,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        Self: OutputLayout<'d>,
        Q: route::Schema,
        Q::Head: request::Read<Q>,
        G: guard::Guard<S>,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<Owner, stream::Key>>,
    {
        account.scope(|mut ledger| {
            let selected = {
                let requests: &mut Records<stream::Key, Self, 9> = requests;
                requests.try_vacant(key, ())
            };
            let mut selected = mem::ManuallyDrop::new(selected);
            let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let call = identify(owner, key);
            mode.observe(life::Event::HeadAdmitted(call));
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
            let ready = carrier.queued() < limits.max_outbound_bytes
                && carrier.streams().headers().is_ready();
            let mut row = match unsafe { input.as_mut_ptr().as_ptr().read() } {
                Ok((row, ())) => row,
                Err(error) => {
                    drop(input.into_uninit());
                    drop(head);
                    return if ready {
                        Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm))
                    } else {
                        Err(Error::Incoming(error))
                    };
                }
            };
            if !ready {
                drop(input.into_uninit());
                unsafe {
                    initialize_duplex::<Self, _, Tag, F, Owner, M, true>(
                        row, head, length, boundary, guarded, carrier, limits, mode,
                    );
                }
                return Ok(ControlFlow::Continue(()));
            }
            let pointer = row.as_mut_ptr().cast::<mem::MaybeUninit<Self>>();
            let value = unsafe { input.vacate(pointer) };
            let (row, value, head) = match unsafe {
                initial_guard::<Self, Q, G, S, _, F, event::Retirement, Owner, M, P, 9, true>(
                    row,
                    value,
                    head,
                    method,
                    app,
                    &mut ledger,
                    carrier,
                    owner,
                    mode,
                    report,
                )
            } {
                Ok(request) => request,
                Err(control) => return Ok(control),
            };
            drop(value);
            unsafe {
                initialize_duplex::<Self, _, Tag, F, Owner, M, false>(
                    row, head, length, boundary, tags, carrier, limits, mode,
                );
            }
            Ok(ControlFlow::Continue(()))
        })
    }

    unsafe fn check_duplex<'row, 'value, Q, G, S, Tag: Copy, O, F, Owner: Copy, M, P>(
        input: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, Self, 9>>, O>,
        method: &Method,
        app: &S,
        next: Tag,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        owner: Owner,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> ControlFlow<numbers::ErrorCode>
    where
        Self: OutputLayout<'d, HeadTag = Tag, BodyTag = Tag, BodyState = State>,
        Q: route::Schema,
        Q::Head: request::Read<Q>,
        G: guard::Guard<S>,
        O: credit::Origin,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<Owner, stream::Key>>,
    {
        type Next<'d, Tag, Q> = response::raw::Duplex<'d, Tag, RequestHead<Q>, event::Buf<'d>>;
        const {
            assert!(size_of::<Self>() >= size_of::<Next<'d, Tag, Q>>());
            assert!(align_of::<Self>() >= align_of::<Next<'d, Tag, Q>>());
        }
        let input = match unsafe {
            guard::<
                Self,
                Q,
                event::Buf<'d>,
                (),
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
                true,
            >(input, method, app, ledger, carrier, owner, mode, report)
        } {
            Ok(input) => input,
            Err(control) => return control,
        };
        let mut root = mem::ManuallyDrop::new(input.into_uninit());
        let metadata = root
            .as_mut_ptr()
            .cast::<Entry<'row, stream::Key, Self, 9>>();
        let mut row = unsafe { metadata.as_ptr().read() };
        let target = row.as_mut_ptr().cast::<Next<'d, Tag, Q>>();
        let previous =
            target.cast::<response::raw::Duplex<'d, Tag, ParsedHead<Q>, event::Buf<'d>>>();
        let head = unsafe { ptr::addr_of!((*previous.as_ptr()).head).read() };
        let head = <Q::Head as request::Read<Q>>::project(head);
        let length = unsafe { ptr::addr_of!((*previous.as_ptr()).content_length).read() };
        unsafe {
            ptr::copy(
                ptr::addr_of!((*previous.as_ptr()).body),
                ptr::addr_of_mut!((*target.as_ptr()).body),
                1,
            );
            ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
            ptr::addr_of_mut!((*target.as_ptr()).content_length).write(length);
            ptr::addr_of_mut!((*target.as_ptr()).tag).write(next);
        }
        let call = identify(owner, row.key());
        row.move_to_back(if carrier.queued() >= limits.max_outbound_bytes {
            Index::at::<4>()
        } else {
            Index::at::<0>()
        });
        if let Some(observer) = mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        ControlFlow::Continue(())
    }
}

impl<'d> Inputs<'d> for Infallible {
    fn reset<C: Copy, F, E, O, M, const LOCAL: bool, const CLOSED: bool>(
        input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        _: &mut credit::raw::Ledger<'_, O>,
        _: &mut Connection<'d, F, E>,
        _: C,
        _: stream::Key,
        _: &mut M,
        _: numbers::ErrorCode,
    ) -> Result<(), payload::Error>
    where
        F: rules::Policy,
        E: event::Evidence,
        O: credit::Origin,
        M: life::Mode<C, stream::Key>,
    {
        match *input {}
    }
}

/// # Safety
/// The native Head and Body layouts match this original row's selected variants.
pub unsafe trait OutputLayout<'d>: Sized {
    type HeadTag: Copy;
    type BodyTag: Copy;
    type BodyState;
    fn state(value: &Self::BodyState) -> State;
    const HEAD: Self::HeadTag;
    const BODY: Self::BodyTag;

    /// # Safety
    /// This exact selected row contains only the Copy Status product.
    unsafe fn status<'row, F, E, C: Copy, M, P, const N: usize, const TASK: bool>(
        row: entry::raw::Slot<'row, stream::Key, Self, N, true>,
        code: Code,
        carrier: &mut Connection<'d, F, E>,
        owner: C,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
        P: Diagnostics<C, M, E, TASK>,
    {
        if !carrier.streams().headers().is_ready() {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        }
        let key = row.key();
        let call = identify(owner, key);
        let writer = match streams::Writer::new(carrier, key) {
            Ok(writer) => writer,
            Err(error) => {
                drop(row.into_uninit());
                let code = error.code();
                let error = report.failure(mode, call, error);
                reject::<_, _, _, _, TASK>(carrier, call, code, mode);
                drop(error);
                return ControlTurn::idle();
            }
        };
        let prepared = match writer.prepare(field::Response::new(code, ()), Boundary::End) {
            Ok(prepared) => prepared,
            Err((writer, error)) if error.is_pressure() => {
                drop(writer);
                return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
            }
            Err((writer, error)) => {
                drop(row.into_uninit());
                let code = error.code();
                let error = report.failure(mode, call, error);
                report.retired(mode, owner, writer.reset::<E>(code));
                if TASK {
                    call.retire(mode, life::Outcome::Rejected);
                }
                drop(error);
                return ControlTurn::idle();
            }
        };
        let output = unsafe { Output::empty(row, life::Outcome::Rejected) };
        unsafe {
            commit::<_, _, _, _, _, _, _, N, true, false, TASK>(
                output,
                prepared,
                (),
                owner,
                life::Outcome::Rejected,
                mode,
                report,
            )
        }
    }

    /// # Safety
    /// The selected End case is payload-free and belongs to this admitted stream.
    unsafe fn end<'row, F, C: Copy, M, P>(
        row: entry::raw::Slot<'row, stream::Key, Self, 9, true>,
        carrier: &mut Connection<'d, F>,
        owner: C,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<C, stream::Key>>,
    {
        let key = row.key();
        let call = identify(owner, key);
        let mut writer = match streams::Writer::new(carrier, key) {
            Ok(writer) => writer,
            Err(error) => {
                drop(row.into_uninit());
                let code = error.code();
                respond(mode, call, &error, report);
                reject::<_, _, _, _, true>(carrier, call, code, mode);
                return ControlTurn::idle();
            }
        };
        match writer.send_parts(&[], &[], Boundary::End, streams::Limit::QUANTUM) {
            Ok(ControlFlow::Break(block)) => {
                drop(writer);
                ControlTurn::blocked(block).apply(row)
            }
            Ok(ControlFlow::Continue(_)) => match writer.finish() {
                Ok(()) => {
                    call.retire(mode, life::Outcome::Completed);
                    drop(row.into_uninit());
                    ControlTurn::complete()
                }
                Err(error) => {
                    drop(row.into_uninit());
                    respond(mode, call, &error, report);
                    call.retire(mode, life::Outcome::Rejected);
                    ControlTurn::idle()
                }
            },
            Err(error) => {
                drop(row.into_uninit());
                let code = error.code();
                respond(mode, call, &error, report);
                if let Some(retired) = writer.reset::<event::Retirement>(code) {
                    retired.release(mode, owner, cause::Staging::Reset);
                }
                call.retire(mode, life::Outcome::Rejected);
                ControlTurn::idle()
            }
        }
    }

    /// # Safety
    /// This exact selected Duplex owns the connection's established duplex hold.
    unsafe fn duplex<'row, D, Tag: Copy, F, Owner: Copy, M, P>(
        mut row: entry::raw::Slot<'row, stream::Key, Self, 9, true>,
        carrier: &mut Connection<'d, F>,
        owner: Owner,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        D: duplex::Session<'d>,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<Owner, stream::Key>>,
    {
        use sark_core::{
            duplex::{
                input::{Feed, Work},
                machine,
            },
            manifold::schedule::{ControlTurn, DataTurn, WorkClass},
        };
        let key = row.key();
        let pointer = row
            .as_mut_ptr()
            .cast::<response::raw::DuplexState<Tag, input::Input<'d, D>>>();
        let step = {
            let duplex = unsafe { &mut (*pointer.as_ptr()).input };
            let mut bytes = [];
            let mut output = write::raw::Slice::new(&mut bytes);
            let (prepared, feed) = duplex.prepare(output.stage(), &mut Vec::new());
            let step = match prepared {
                Ok(None) => machine::Transaction::Idle,
                Err(error) => machine::Transaction::Violation(error),
                Ok(Some(mut emission)) => {
                    let end = emission.end();
                    let output = emission.output();
                    let parent = ptr::NonNull::from(&mut *output);
                    match output {
                        Some(data) => {
                            let data = ptr::NonNull::from(data);
                            let boundary = match end {
                                machine::End::Open => Boundary::More,
                                machine::End::FinishOutput | machine::End::FinishSession => {
                                    Boundary::End
                                }
                            };
                            let result = {
                                match streams::Writer::new(carrier, key) {
                                    Ok(mut writer) => unsafe {
                                        writer.send_data(
                                            data,
                                            parent,
                                            boundary,
                                            &mut owners::Sink::new(mode, owner),
                                        )
                                    },
                                    Err(error) => Err(error),
                                }
                            };
                            match result {
                                Ok(ControlFlow::Break(block)) => {
                                    emission.pending(ControlFlow::Break(block))
                                }
                                Ok(ControlFlow::Continue(_)) => {
                                    if emission.output().is_none() {
                                        machine::Transaction::Committed {
                                            receipt: ControlFlow::Continue(()),
                                            after: emission.commit(),
                                        }
                                    } else {
                                        emission.pending(ControlFlow::Continue(()))
                                    }
                                }
                                Err(error) => {
                                    let code = reported(owner, key, error, mode, report);
                                    machine::Transaction::Rejected(emission.reject(code))
                                }
                            }
                        }
                        None => match end {
                            machine::End::Open => machine::Transaction::Committed {
                                receipt: ControlFlow::Continue(()),
                                after: emission.commit(),
                            },
                            machine::End::FinishOutput | machine::End::FinishSession => {
                                let result = {
                                    match streams::Writer::new(carrier, key) {
                                        Ok(mut writer) => writer.send_parts(
                                            &[],
                                            &[],
                                            Boundary::End,
                                            streams::Limit::QUANTUM,
                                        ),
                                        Err(error) => Err(error),
                                    }
                                };
                                match result {
                                    Ok(ControlFlow::Continue(_)) => {
                                        machine::Transaction::Committed {
                                            receipt: ControlFlow::Continue(()),
                                            after: emission.commit(),
                                        }
                                    }
                                    Ok(ControlFlow::Break(block)) => {
                                        emission.pending(ControlFlow::Break(block))
                                    }
                                    Err(error) => {
                                        let code = reported(owner, key, error, mode, report);
                                        machine::Transaction::Rejected(emission.reject(code))
                                    }
                                }
                            }
                        },
                    }
                }
            };
            match feed {
                Feed::Idle | Feed::Consumed(()) => {}
            }
            step
        };
        let code = match step {
            machine::Transaction::Idle => {
                return ControlTurn::from_step(DataTurn::Idle, WorkClass::Data).apply(row);
            }
            machine::Transaction::Pending {
                receipt: ControlFlow::Break(block),
            } => {
                return ControlTurn::from_step(DataTurn::Blocked(block), WorkClass::Data)
                    .apply(row);
            }
            machine::Transaction::Pending {
                receipt: ControlFlow::Continue(()),
            }
            | machine::Transaction::Committed {
                after: machine::After::Turn,
                ..
            } => {
                return ControlTurn::from_step(
                    DataTurn::Progress(WorkClass::Data),
                    WorkClass::Data,
                )
                .apply(row);
            }
            machine::Transaction::Committed {
                after: machine::After::Idle,
                ..
            } => {
                let step = match unsafe { &(*pointer.as_ptr()).input }.work() {
                    Work::Idle => DataTurn::Idle,
                    Work::Ready => DataTurn::Progress(WorkClass::Data),
                };
                return ControlTurn::from_step(step, WorkClass::Data).apply(row);
            }
            machine::Transaction::Committed {
                after: machine::After::Finished,
                ..
            } => {
                unsafe { pointer.as_ptr().drop_in_place() };
                drop(row.into_uninit());
                unsafe { carrier.streams().unhold(key) };
                identify(owner, key).retire(mode, life::Outcome::Completed);
                return ControlTurn::from_step(DataTurn::Complete, WorkClass::Data);
            }
            machine::Transaction::Rejected(code) => code,
            machine::Transaction::Violation(
                machine::Violation::OutputAfterFinish | machine::Violation::PrefixPending,
            ) => numbers::ErrorCode::InternalError,
        };
        unsafe { pointer.as_ptr().drop_in_place() };
        drop(row.into_uninit());
        unsafe { carrier.streams().unhold(key) };

        reject::<_, _, _, _, true>(carrier, identify(owner, key), code, mode);
        ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
    }

    /// # Safety
    /// The selected DuplexHead owns the still-live hold and pending HPACK transaction.
    unsafe fn head<'row, D, Tag: Copy, F, Owner: Copy, M, P>(
        mut row: entry::raw::Slot<'row, stream::Key, Self, 9, true>,
        duo_tag: Tag,
        carrier: &mut Connection<'d, F>,
        owner: Owner,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        D: duplex::Session<'d>,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<Owner, stream::Key>>,
    {
        let key = row.key();
        let pointer = row
            .as_mut_ptr()
            .cast::<response::raw::DuplexState<Tag, input::Input<'d, D>>>();
        let call = identify(owner, key);
        match carrier.streams().headers().try_commit(key) {
            Ok(ControlFlow::Break(_)) => {
                ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row)
            }
            Ok(ControlFlow::Continue(())) => {
                if M::ENABLED || <M::Observer as Transitions>::ENABLED {
                    mode.observe(life::Event::ResponseCommitted {
                        exchange: call,
                        body_bytes: 0,
                        charge: hold::Charge::default(),
                        linked: hold::Charge::default(),
                    });
                }
                unsafe { (*pointer.as_ptr()).tag = duo_tag };
                ControlTurn::from_step(DataTurn::Progress(WorkClass::Data), WorkClass::Data)
                    .apply(row)
            }
            Err(error) => {
                unsafe { pointer.as_ptr().drop_in_place() };
                drop(row.into_uninit());
                unsafe { carrier.streams().unhold(key) };
                let code = reported(owner, key, error, mode, report);

                reject::<_, _, _, _, true>(carrier, call, code, mode);
                ControlTurn::idle()
            }
        }
    }

    /// # Safety
    /// This selected pre-admission Duplex owns head/Buf and the complete Status destination.
    unsafe fn reject<'row, Tag: Copy, H, F, C: Copy, M, P>(
        mut row: entry::raw::Slot<'row, stream::Key, Self, 9, true>,
        status: Code,
        code_tag: Tag,
        carrier: &mut Connection<'d, F>,
        owner: C,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<C, stream::Key>>,
    {
        const {
            assert!(size_of::<Self>() >= size_of::<response::raw::Status<Tag>>());
            assert!(align_of::<Self>() >= align_of::<response::raw::Status<Tag>>());
        }
        if !carrier.streams().headers().is_ready() {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        }
        let product = row
            .as_mut_ptr()
            .cast::<response::raw::Duplex<'d, Tag, H, event::Buf<'d>>>();
        let pointer = product.cast::<response::raw::Status<Tag>>();
        unsafe {
            product.as_ptr().drop_in_place();
            pointer.as_ptr().write(response::raw::Status {
                tag: code_tag,
                code: status,
            });
            Self::status::<_, _, _, _, _, 9, true>(row, status, carrier, owner, mode, report)
        }
    }

    /// # Safety
    /// The selected Duplex product and its successor are in this exact request row.
    /// Its Buf belongs to this connection's private ingress Header.
    unsafe fn respond<
        'row,
        'env,
        Constructor,
        D,
        Tag: Copy,
        Q,
        Route,
        S,
        F,
        Owner: Copy,
        M,
        P,
        const FAMILY: usize,
        const FINISHED: bool,
    >(
        mut row: entry::raw::Slot<'row, stream::Key, Self, 9, true>,
        code_tag: Tag,
        head_tag: Tag,
        duo_tag: Tag,
        app: &'env S,
        carrier: &mut Connection<'d, F>,
        owner: Owner,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        'd: 'env,
        D: duplex::Session<'d>,
        Q: route::Schema,
        <Q as route::Schema>::Body: flow::raw::Buffer<'d>,
        for<'value> Q: route::Project<
                'd,
                &'value mut <<Q as route::Schema>::Body as flow::raw::Buffer<'d>>::Ready<'env>,
                Infallible,
            >,
        Route: duplex::Route<'env, S, Request = Q>,
        Route::Session: duplex::Session<'d>,
        Constructor: duplex::Construct<Route::Session, FAMILY, Output = D>,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<Owner, stream::Key>>,
    {
        use sark_core::{duplex, request::Projection, route::Project};
        type Destination<'d, T, D> = response::raw::DuplexState<T, input::Input<'d, D>>;
        const {
            assert!(size_of::<Self>() >= size_of::<Destination<'d, Tag, D>>());
            assert!(align_of::<Self>() >= align_of::<Destination<'d, Tag, D>>());
        }
        let pointer =
            row.as_mut_ptr()
                .cast::<response::raw::Duplex<'d, Tag, RequestHead<Q>, event::Buf<'d>>>();
        if matches!(unsafe { (*pointer.as_ptr()).content_length }, Some(1..)) {
            return unsafe {
                Self::reject::<Tag, RequestHead<Q>, _, _, _, _>(
                    row,
                    Code::BAD_REQUEST,
                    code_tag,
                    carrier,
                    owner,
                    mode,
                    report,
                )
            };
        }
        if !carrier.streams().headers().is_ready() {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        }
        let session = {
            let view = <Q::Head as Projection<Q>>::borrow::<storage::Bytes>(unsafe {
                &(*pointer.as_ptr()).head
            });
            let mut ready = <<Q as route::Schema>::Body as flow::raw::Buffer<'d>>::empty_at(&[]);
            match <Q as Project<
                'd,
                &mut <<Q as route::Schema>::Body as flow::raw::Buffer<'d>>::Ready<'env>,
                Infallible,
            >>::try_view(&view, &mut ready)
            {
                Ok(request) => Ok(<Route as duplex::Route<'env, S>>::open::<_, _, Infallible>(
                    request, app,
                )),
                Err(error) => Err(<Q as Project<
                    'd,
                    &mut <<Q as route::Schema>::Body as flow::raw::Buffer<'d>>::Ready<'env>,
                    Infallible,
                >>::reject(error)
                .status()),
            }
        };
        let session = match session {
            Ok(session) => session,
            Err(status) => {
                return unsafe {
                    Self::reject::<Tag, RequestHead<Q>, _, _, _, _>(
                        row, status, code_tag, carrier, owner, mode, report,
                    )
                };
            }
        };
        let key = row.key();
        let target = pointer.cast::<Destination<'d, Tag, D>>();
        unsafe { ptr::addr_of_mut!((*pointer.as_ptr()).head).drop_in_place() };
        let session = <Constructor as duplex::Construct<_, FAMILY>>::construct(session);
        let body = unsafe { ptr::addr_of!((*pointer.as_ptr()).body).read() };
        let value = if FINISHED {
            input::Input::finished(session, body)
        } else {
            input::Input::open(session, body)
        };
        unsafe {
            target.as_ptr().write(response::raw::DuplexState {
                tag: head_tag,
                input: value,
            });
        }
        if let Err(error) = carrier.streams().headers().prepare(
            key,
            field::Response::new(Code::OK, ()),
            Boundary::More,
        ) {
            let code = reported(owner, key, error, mode, report);
            unsafe { target.as_ptr().drop_in_place() };
            drop(row.into_uninit());

            reject::<_, _, _, _, true>(carrier, identify(owner, key), code, mode);
            return ControlTurn::idle();
        }
        unsafe {
            carrier.streams().hold(key);
            Self::head::<D, Tag, _, _, _, _>(row, duo_tag, carrier, owner, mode, report)
        }
    }
}

pub trait Diagnostics<C: Copy, M, E: event::Evidence, const TASK: bool>:
    Response<exchange::Id<C, stream::Key>>
{
    type Retained;
    fn failure(
        &mut self,
        mode: &mut M,
        call: exchange::Id<C, stream::Key>,
        error: crate::conn::Error,
    ) -> Self::Retained
    where
        Self: Sized,
        M: life::Mode<C, stream::Key>,
    {
        if TASK {
            respond(mode, call, &error, self);
        }
        self.after(call, error)
    }
    fn after(
        &mut self,
        call: exchange::Id<C, stream::Key>,
        error: crate::conn::Error,
    ) -> Self::Retained;
    fn retired(&mut self, mode: &mut M, owner: C, value: Option<E::Retired>);
}

impl<C, M, P> Diagnostics<C, M, event::Retirement, true> for P
where
    C: Copy,
    M: life::Mode<C, stream::Key>,
    P: Response<exchange::Id<C, stream::Key>>,
{
    type Retained = crate::conn::Error;
    fn after(
        &mut self,
        _: exchange::Id<C, stream::Key>,
        error: crate::conn::Error,
    ) -> crate::conn::Error {
        error
    }
    fn retired(&mut self, mode: &mut M, owner: C, value: Option<event::Retirement>) {
        if let Some(value) = value {
            value.release(mode, owner, cause::Staging::Reset);
        }
    }
}

impl<C: Copy, E: event::Evidence, P> Diagnostics<C, mode::Disabled, E, false> for P
where
    P: Diagnostic<Infallible, C>,
{
    type Retained = ();
    fn after(&mut self, call: exchange::Id<C, stream::Key>, error: crate::conn::Error) {
        use server::app::Error;

        self.diagnostic(call.connection(), Error::Connection(error));
    }
    fn retired(&mut self, _: &mut mode::Disabled, _: C, value: Option<E::Retired>) {
        drop(value);
    }
}

pub trait StreamEnd<'d, C: Copy>: Sized {
    /// # Safety
    /// key names this same registered, initialized, held Body.
    unsafe fn resume(self, key: stream::Key) -> Result<(), (Self, numbers::ErrorCode)>;
    /// # Safety
    /// call names the initialized task in this same Scope and registry.
    unsafe fn cancel<M: life::Mode<C, stream::Key>>(
        self,
        call: exchange::Id<C, stream::Key>,
        mode: &mut M,
    );
}

impl<'d, C: Copy> StreamEnd<'d, C> for Infallible {
    unsafe fn resume(self, _: stream::Key) -> Result<(), (Self, numbers::ErrorCode)> {
        match self {}
    }
    unsafe fn cancel<M: life::Mode<C, stream::Key>>(
        self,
        _: exchange::Id<C, stream::Key>,
        _: &mut M,
    ) {
        match self {}
    }
}

impl<'brand, 'd, ID, Flat> StreamEnd<'d, conn::Id<'d, ID>>
    for (
        Pin<
            &mut scope::Scope<
                'brand,
                schedule::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
            >,
        >,
        &mut Flat::Quotas,
        &mut registry::Table,
        &mut direct::Table<stream::Key, schedule::Id<'brand, 'd, ID>>,
    )
where
    ID: Identity + 'd,
    Flat: task::Storage<'d> + BodyResume<'d, ID>,
{
    unsafe fn resume(mut self, key: stream::Key) -> Result<(), (Self, numbers::ErrorCode)> {
        let Some(task) = self.2.entry(self.3, key) else {
            return Err((self, numbers::ErrorCode::InternalError));
        };
        let mut entries = self.0.as_mut().scope();
        let entry: schedule::Entry<'_, 'd, Flat, Target<'d, ID>, Target<'d, ID>> = unsafe {
            depot::raw::Proof::<_, Initialized<()>>::new((entries.as_mut(), task.task().position()))
        }
        .into();
        unsafe { Flat::resume(entry) };
        Ok(())
    }

    unsafe fn cancel<M: life::Mode<conn::Id<'d, ID>, stream::Key>>(
        self,
        call: exchange::Id<conn::Id<'d, ID>, stream::Key>,
        mode: &mut M,
    ) {
        if let Some(task) = self.2.take_stream(self.3, call.stream()) {
            unsafe { task.cancel(self.0, self.1, call, mode) };
        }
    }
}

impl<'slot, 'reg, 'quota, 'd, ID, F, Case, S, Task, const N: usize> StreamEnd<'d, conn::Id<'d, ID>>
    for (
        schedule::Entry<'slot, 'd, F, Target<'d, ID>, Target<'d, ID>, Case>,
        registry::Entry<'reg, Task>,
        [&'quota mut u32; N],
    )
where
    ID: Identity + 'd,
    Case: selected::Variant<F, Value = task::Body<Case, S>>,
{
    unsafe fn resume(mut self, _: stream::Key) -> Result<(), (Self, numbers::ErrorCode)> {
        self.0.value().clear_held();
        drop(self.1);
        self.0.wake();
        Ok(())
    }

    unsafe fn cancel<M: life::Mode<conn::Id<'d, ID>, stream::Key>>(
        self,
        call: exchange::Id<conn::Id<'d, ID>, stream::Key>,
        mode: &mut M,
    ) {
        self.1.discard();
        let target = self.0.discard();
        for left in self.2 {
            *left += 1;
        }
        if target.unreported() {
            mode.observe(life::Event::TaskCancelled(call));
        }
    }
}

pub trait Stored<'d, C: Copy> {
    type Stream: StreamEnd<'d, C>;
    fn into_stream(self) -> Result<Option<Self::Stream>, numbers::ErrorCode>;
}
impl<'d, C: Copy> Stored<'d, C> for () {
    type Stream = Infallible;
    fn into_stream(self) -> Result<Option<Infallible>, numbers::ErrorCode> {
        Ok(None)
    }
}
impl<'d, C: Copy, T: StreamEnd<'d, C>> Stored<'d, C> for Result<Option<T>, numbers::ErrorCode> {
    type Stream = T;
    fn into_stream(self) -> Result<Option<T>, numbers::ErrorCode> {
        self
    }
}

pub struct Output<
    'row,
    'd,
    I: OutputLayout<'d>,
    const N: usize,
    const LIVE: bool,
    const HEAD: bool,
    const TAGGED: bool,
> {
    row: mem::ManuallyDrop<entry::raw::Slot<'row, stream::Key, I, N, LIVE>>,
    lifetime: PhantomData<&'d ()>,
}

impl<
    'row,
    'd,
    I: OutputLayout<'d>,
    const N: usize,
    const LIVE: bool,
    const HEAD: bool,
    const TAGGED: bool,
> Output<'row, 'd, I, N, LIVE, HEAD, TAGGED>
{
    pub fn key(&self) -> stream::Key {
        self.row.key()
    }

    fn into_row(self) -> entry::raw::Slot<'row, stream::Key, I, N, LIVE> {
        let mut this = mem::ManuallyDrop::new(self);
        unsafe { mem::ManuallyDrop::take(&mut this.row) }
    }

    pub fn retain(self) -> entry::raw::Slot<'row, stream::Key, I, N, true> {
        // SAFETY: This exclusively held row still contains its initialized output.
        let mut row = self.into_row();
        if !TAGGED {
            unsafe {
                if HEAD {
                    row.as_mut_ptr()
                        .cast::<I::HeadTag>()
                        .as_ptr()
                        .write(I::HEAD);
                } else {
                    row.as_mut_ptr()
                        .cast::<I::BodyTag>()
                        .as_ptr()
                        .write(I::BODY);
                }
            }
        }
        unsafe { row.assume_init() }
    }
}

impl<
    'd,
    I: OutputLayout<'d>,
    const N: usize,
    const LIVE: bool,
    const HEAD: bool,
    const TAGGED: bool,
> Drop for Output<'_, 'd, I, N, LIVE, HEAD, TAGGED>
{
    fn drop(&mut self) {
        // SAFETY: The exclusive vacancy retains the allocation through native payload Drop.
        let mut vacant = unsafe { mem::ManuallyDrop::take(&mut self.row) }.into_uninit();
        let pointer = vacant.as_mut_ptr();
        unsafe {
            if HEAD {
                response::raw::HeadLayout::<'d, I::HeadTag>::head::<I>(pointer)
                    .as_ptr()
                    .drop_in_place();
            } else {
                let body = pointer
                    .cast::<response::raw::BodyLayout<'d, I::BodyTag, I::BodyState>>()
                    .as_ptr();
                ptr::addr_of_mut!((*body).pending).drop_in_place();
                ptr::addr_of_mut!((*body).state).drop_in_place();
            }
        }
        drop(vacant);
    }
}

impl<'row, 'd, I: OutputLayout<'d>, const N: usize, const LIVE: bool, const HEAD: bool>
    Output<'row, 'd, I, N, LIVE, HEAD, true>
{
    /// # Safety
    /// The selected complete Head or Body is this exact row's initialized variant.
    pub unsafe fn selected(row: entry::raw::Slot<'row, stream::Key, I, N, LIVE>) -> Self {
        Self {
            row: mem::ManuallyDrop::new(row),
            lifetime: PhantomData,
        }
    }
}

impl<'row, 'd, I: OutputLayout<'d>, const N: usize, const LIVE: bool>
    Output<'row, 'd, I, N, LIVE, true, false>
{
    /// # Safety
    /// Every previous owner and loan in this original row has ended.
    unsafe fn empty(
        mut row: entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
        outcome: life::Outcome,
    ) -> Self {
        let dest = unsafe { response::raw::HeadLayout::<I::HeadTag>::head::<I>(row.as_mut_ptr()) };
        let target = response::Head::new(
            unsafe { slot::raw::Vacant::new(&mut *dest.as_ptr().cast::<mem::MaybeUninit<_>>()) },
            State::Complete(outcome),
            response::Count::Pending,
        );
        drop(target.into_uninit());
        unsafe { Self::initialized(row) }
    }

    /// # Safety
    /// The final native Head is initialized; all prior input fields and loans ended.
    pub unsafe fn initialized(row: entry::raw::Slot<'row, stream::Key, I, N, LIVE>) -> Self {
        const {
            assert!(size_of::<I>() >= size_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
            assert!(align_of::<I>() >= align_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
        }
        Self {
            row: mem::ManuallyDrop::new(row),
            lifetime: PhantomData,
        }
    }
}

impl<'row, 'd, I: OutputLayout<'d>, const N: usize, const LIVE: bool, const TAGGED: bool>
    Output<'row, 'd, I, N, LIVE, true, TAGGED>
{
    fn head(&mut self) -> &mut response::Head<'d> {
        unsafe {
            &mut (*self
                .row
                .as_mut_ptr()
                .cast::<response::raw::HeadLayout<'d, I::HeadTag>>()
                .as_ptr())
            .head
        }
    }

    fn into_body(self) -> Output<'row, 'd, I, N, LIVE, false, false> {
        use response::raw::{BodyLayout, HeadLayout};
        const {
            assert!(!mem::needs_drop::<State>());
            assert!(
                size_of::<HeadLayout<'d, I::HeadTag>>()
                    >= size_of::<BodyLayout<'d, I::BodyTag, I::BodyState>>()
            );
            assert!(
                align_of::<HeadLayout<'d, I::HeadTag>>()
                    >= align_of::<BodyLayout<'d, I::BodyTag, I::BodyState>>()
            );
            assert!(size_of::<I::HeadTag>() == size_of::<I::BodyTag>());
            assert!(align_of::<I::HeadTag>() == align_of::<I::BodyTag>());
            assert!(
                offset_of!(HeadLayout<'d, I::HeadTag>, head)
                    + offset_of!(response::Head<'d>, pending)
                    == offset_of!(BodyLayout<'d, I::BodyTag, I::BodyState>, pending)
            );
            assert!(
                offset_of!(HeadLayout<'d, I::HeadTag>, head)
                    + offset_of!(response::Head<'d>, state)
                    == offset_of!(BodyLayout<'d, I::BodyTag, I::BodyState>, state)
            );
        }
        Output {
            row: mem::ManuallyDrop::new(self.into_row()),
            lifetime: PhantomData,
        }
    }
}

impl<'row, 'd, I: OutputLayout<'d>, const N: usize, const LIVE: bool, const TAGGED: bool>
    Output<'row, 'd, I, N, LIVE, false, TAGGED>
{
    fn pending(&mut self) -> &mut response::raw::Pending<'d> {
        unsafe {
            let body = self
                .row
                .as_mut_ptr()
                .cast::<response::raw::BodyLayout<'d, I::BodyTag, I::BodyState>>()
                .as_ptr();
            &mut *ptr::addr_of_mut!((*body).pending)
        }
    }

    fn state(&mut self) -> &I::BodyState {
        unsafe {
            let body = self
                .row
                .as_mut_ptr()
                .cast::<response::raw::BodyLayout<'d, I::BodyTag, I::BodyState>>()
                .as_ptr();
            &*ptr::addr_of!((*body).state)
        }
    }
}

pub(in crate::server) unsafe fn head<
    'row,
    'd,
    I,
    F,
    E,
    C: Copy,
    M,
    P,
    T,
    const N: usize,
    const LIVE: bool,
    const TAGGED: bool,
    const TASK: bool,
    const COMMIT: bool,
>(
    mut output: Output<'row, 'd, I, N, LIVE, true, TAGGED>,
    mut writer: streams::Writer<
        '_,
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    progress: Result<ControlFlow<crate::conn::DataBlock>, crate::conn::Error>,
    owner: C,
    end: ControlFlow<life::Outcome, T>,
    mode: &mut M,
    report: &mut P,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: OutputLayout<'d>,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<C, stream::Key, Observer: Transitions>,
    P: Diagnostics<C, M, E, TASK>,
    T: StreamEnd<'d, C>,
{
    let call = identify(owner, output.key());
    match progress {
        Ok(ControlFlow::Break(block)) => {
            drop(writer);
            return ControlTurn::blocked(block).apply(output.retain());
        }
        Err(error) => {
            drop(output);
            if COMMIT {
                let _ = writer.clear();
            }
            let code = error.code();
            let error = report.failure(mode, call, error);
            if let ControlFlow::Continue(task) = end {
                unsafe { task.cancel(call, mode) };
            }
            report.retired(mode, owner, writer.reset::<E>(code));
            if TASK {
                call.retire(mode, life::Outcome::Rejected);
            }
            drop(error);
            return ControlTurn::idle();
        }
        Ok(ControlFlow::Continue(())) => {}
    }
    if !output.head().pending.is_empty() {
        if TASK {
            output.head().observe(mode, call);
        }
        return unsafe {
            send::<_, _, _, _, _, _, _, N, LIVE, false, TASK>(
                output.into_body(),
                writer,
                owner,
                end,
                mode,
                report,
            )
        };
    }
    match end {
        ControlFlow::Break(outcome) => {
            let settled = matches!(output.head().count, response::Count::Settled);
            let finished = writer.finish();
            if TASK {
                output.head().observe(mode, call);
            }
            if let Err(error) = finished {
                drop(output);
                let error = report.failure(mode, call, error);
                if TASK {
                    call.retire(mode, life::Outcome::Rejected);
                }
                drop(error);
                return ControlTurn::idle();
            }
            if TASK {
                call.retire(mode, outcome);
            }
            drop(output);
            if TASK && settled {
                ControlTurn::idle()
            } else {
                ControlTurn::complete()
            }
        }
        ControlFlow::Continue(task) => {
            if TASK {
                output.head().observe(mode, call);
            }
            match unsafe { task.resume(call.stream()) } {
                Ok(()) => {
                    drop(writer);
                    drop(output);
                    ControlTurn::idle()
                }
                Err((task, code)) => {
                    drop(output);
                    unsafe { task.cancel(call, mode) };
                    report.retired(mode, owner, writer.reset::<E>(code));
                    call.retire(mode, life::Outcome::Rejected);
                    ControlTurn::idle()
                }
            }
        }
    }
}

pub(in crate::server) unsafe fn send<
    'row,
    'd,
    I,
    F,
    E,
    C: Copy,
    M,
    P,
    T,
    const N: usize,
    const LIVE: bool,
    const TAGGED: bool,
    const TASK: bool,
>(
    mut output: Output<'row, 'd, I, N, LIVE, false, TAGGED>,
    mut writer: streams::Writer<
        '_,
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    owner: C,
    end: ControlFlow<life::Outcome, T>,
    mode: &mut M,
    report: &mut P,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: OutputLayout<'d>,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<C, stream::Key>,
    P: Diagnostics<C, M, E, TASK>,
    T: StreamEnd<'d, C>,
{
    let call = identify(owner, output.key());
    let boundary = match &end {
        ControlFlow::Break(_) => Boundary::End,
        ControlFlow::Continue(_) => Boundary::More,
    };
    let result = writer.send_pending::<TASK, _, _>(
        output.pending(),
        boundary,
        &mut owners::Sink::new(mode, owner),
    );
    match result {
        Ok(ControlFlow::Break(block)) => {
            drop(writer);
            ControlTurn::from_step(DataTurn::Blocked(block), WorkClass::Data).apply(output.retain())
        }
        Ok(ControlFlow::Continue(_)) if !output.pending().is_empty() => {
            drop(writer);
            ControlTurn::from_step(DataTurn::Progress(WorkClass::Data), WorkClass::Data)
                .apply(output.retain())
        }
        Ok(ControlFlow::Continue(_)) => match end {
            ControlFlow::Break(outcome) => {
                let finished = writer.finish();
                drop(output);
                match finished {
                    Ok(()) => {
                        if TASK {
                            call.retire(mode, outcome);
                        }
                        ControlTurn::from_step(DataTurn::Complete, WorkClass::Data)
                    }
                    Err(error) => {
                        let error = report.failure(mode, call, error);
                        if TASK {
                            call.retire(mode, life::Outcome::Rejected);
                        }
                        drop(error);
                        ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
                    }
                }
            }
            ControlFlow::Continue(task) => match unsafe { task.resume(call.stream()) } {
                Ok(()) => {
                    drop(writer);
                    drop(output);
                    ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
                }
                Err((task, code)) => {
                    drop(output);
                    unsafe { task.cancel(call, mode) };
                    report.retired(mode, owner, writer.reset::<E>(code));
                    call.retire(mode, life::Outcome::Rejected);
                    ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
                }
            },
        },
        Err(error) => {
            let code = error.code();
            if TASK {
                respond(mode, call, &error, report);
            }
            let charge = if M::ENABLED {
                output.pending().retention()
            } else {
                hold::Charge::default()
            };
            drop(output);
            if TASK && M::ENABLED {
                owners::Projection::new(mode).apply(Effect::new(
                    call,
                    charge,
                    Change::StagingReleased(cause::Staging::Reset),
                ));
            }
            let error = report.after(call, error);
            if let ControlFlow::Continue(task) = end {
                unsafe { task.cancel(call, mode) };
            }
            report.retired(mode, owner, writer.reset::<E>(code));
            if TASK {
                call.retire(mode, life::Outcome::Rejected);
            }
            drop(error);
            ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
        }
    }
}

pub(in crate::server) unsafe fn commit<
    'row,
    'carrier,
    'd,
    I,
    F,
    E,
    C: Copy,
    M,
    P,
    A,
    const N: usize,
    const LIVE: bool,
    const TAGGED: bool,
    const TASK: bool,
>(
    output: Output<'row, 'd, I, N, LIVE, true, TAGGED>,
    prepared: streams::Writer<
        'carrier,
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
        NonNull<Encoded>,
    >,
    stored: A,
    owner: C,
    outcome: life::Outcome,
    mode: &mut M,
    report: &mut P,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: OutputLayout<'d>,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<C, stream::Key, Observer: Transitions>,
    P: Diagnostics<C, M, E, TASK>,
    A: Stored<'d, C>,
{
    let call = identify(owner, output.key());
    let end = match stored.into_stream() {
        Ok(Some(stream)) => {
            mode.observe(life::Event::TaskAdmitted(call));
            ControlFlow::Continue(stream)
        }
        Ok(None) => ControlFlow::Break(outcome),
        Err(code) => {
            let writer = prepared.discard();
            drop(output);
            report.retired(mode, owner, writer.reset::<E>(code));
            if TASK {
                call.retire(mode, life::Outcome::Rejected);
            }
            return ControlTurn::idle();
        }
    };
    let (writer, progress) = prepared.commit();
    let progress = progress.map(|step| step.map_break(|_| crate::conn::DataBlock::Egress));
    unsafe {
        head::<_, _, _, _, _, _, _, N, LIVE, TAGGED, TASK, true>(
            output, writer, progress, owner, end, mode, report,
        )
    }
}

fn reported<C: Copy, M: life::Mode<C, stream::Key>, P: Response<exchange::Id<C, stream::Key>>>(
    owner: C,
    key: stream::Key,
    error: crate::conn::Error,
    mode: &mut M,
    report: &mut P,
) -> numbers::ErrorCode {
    let code = error.code();
    respond(mode, identify(owner, key), &error, report);
    code
}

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
    I: OutputLayout<'d>,
    B: response::raw::Guarded,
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
    P: Diagnostics<Owner, M, E, TASK>,
{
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
        response::raw::Encoder::<_, M, (), Owner, true>::new(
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
            Ok((prepared, ())) => prepared,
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
    P: Diagnostics<Owner, M, E, TASK>,
{
    let call = identify(owner, key);
    let mut temp = mem::MaybeUninit::uninit();
    let mut output = response::Head::new(
        slot::raw::Vacant::new(&mut temp),
        State::Complete(life::Outcome::Rejected),
        response::Count::Pending,
    );
    let encoder = unsafe {
        response::raw::Encoder::<_, M, (), Owner, true>::new(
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
        Ok((prepared, ())) => prepared,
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

impl<'row, 'd, I: OutputLayout<'d>, const N: usize> Output<'row, 'd, I, N, true, true, true> {
    /// # Safety
    /// end identifies the same held task, or the completed outcome of this output.
    pub unsafe fn write<F, E, C: Copy, M, P, T, const TASK: bool>(
        mut self,
        carrier: &mut Connection<'d, F, E>,
        owner: C,
        end: ControlFlow<life::Outcome, T>,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
        P: Diagnostics<C, M, E, TASK>,
        T: StreamEnd<'d, C>,
    {
        let key = self.key();
        let call = identify(owner, key);
        let (writer, progress) = match streams::Writer::resume(carrier, key) {
            Ok(value) => value,
            Err(error) => {
                drop(self);
                let code = error.code();
                let error = report.failure(mode, call, error);
                if let ControlFlow::Continue(task) = end {
                    unsafe { task.cancel(call, mode) };
                }
                reject::<_, _, _, _, TASK>(carrier, call, code, mode);
                drop(error);
                return ControlTurn::idle();
            }
        };
        let end = if TASK {
            match self.head().state {
                State::Complete(outcome) => ControlFlow::Break(outcome),
                State::Streaming => end,
            }
        } else {
            end
        };
        unsafe {
            head::<_, _, _, _, _, _, _, N, true, true, TASK, false>(
                self, writer, progress, owner, end, mode, report,
            )
        }
    }
}

impl<'row, 'd, I: OutputLayout<'d>, const N: usize> Output<'row, 'd, I, N, true, false, true> {
    /// # Safety
    /// Body owns its published nonempty Pending; end names the same held task or completed outcome.
    pub unsafe fn write<F, E, C: Copy, M, P, T, const TASK: bool>(
        mut self,
        carrier: &mut Connection<'d, F, E>,
        owner: C,
        end: ControlFlow<life::Outcome, T>,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
        P: Diagnostics<C, M, E, TASK>,
        T: StreamEnd<'d, C>,
    {
        let key = self.key();
        let call = identify(owner, key);
        let writer = match streams::Writer::new(carrier, key) {
            Ok(value) => value,
            Err(error) => {
                let code = error.code();
                if TASK {
                    respond(mode, call, &error, report);
                }
                let charge = if TASK && M::ENABLED {
                    self.pending().retention()
                } else {
                    hold::Charge::default()
                };
                drop(self);
                if TASK && M::ENABLED {
                    owners::Projection::new(mode).apply(Effect::new(
                        call,
                        charge,
                        Change::StagingReleased(cause::Staging::Reset),
                    ));
                }
                let error = report.after(call, error);
                if let ControlFlow::Continue(task) = end {
                    unsafe { task.cancel(call, mode) };
                }
                reject::<_, _, _, _, TASK>(carrier, call, code, mode);
                drop(error);
                return ControlTurn::from_step(DataTurn::Idle, WorkClass::Data);
            }
        };
        let end = match I::state(self.state()) {
            State::Complete(outcome) => ControlFlow::Break(outcome),
            State::Streaming => end,
        };
        unsafe {
            send::<_, _, _, _, _, _, _, N, true, true, TASK>(self, writer, owner, end, mode, report)
        }
    }
}

pub trait Terminal<'d, ID, R, Flat, const ROUTE: usize, const N: usize>
where
    ID: Identity + 'd,
    R: Worker<'d, ID>,
    Flat: task::Place<'d, R, ROUTE, N>,
{
    /// # Safety
    /// All three entries name the same selected task and request; headers are idle.
    unsafe fn complete<'slot, 'reg, 'row, Queue, M, P, F, const LIVE: bool>(
        native: &mut Completion<'_, 'd, ID, R, M, P, F>,
        vacant: selected::Vacant<'slot, 'd, Flat, Target<'d, ID>, Queue>,
        id: Id<'d>,
        complete: Flat::Output,
        binding: registry::Entry<'reg, R::Task>,
        incoming: entry::raw::Slot<'row, stream::Key, R::Incoming, 9, LIVE>,
        quota: [&mut u32; N],
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        'd: 'row,
        Queue: selected::Placement<'slot, 'd, Source = Target<'d, ID>>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy;
}

impl<'d, ID, R, Flat, Case, S, const ROUTE: usize, const N: usize>
    Terminal<'d, ID, R, Flat, ROUTE, N> for task::Body<Case, S>
where
    ID: Identity + 'd,
    R: Worker<'d, ID>,
    Flat: task::Place<'d, R, ROUTE, N>,
    Flat::Output: dispatch::Response<'d, 'd, Flat::Route, Infallible, Stream = S>,
    Case: Copy + Default + selected::Variant<Flat, Value = Self>,
{
    unsafe fn complete<'slot, 'reg, 'row, Queue, M, P, F, const LIVE: bool>(
        native: &mut Completion<'_, 'd, ID, R, M, P, F>,
        mut vacant: selected::Vacant<'slot, 'd, Flat, Target<'d, ID>, Queue>,
        id: Id<'d>,
        complete: Flat::Output,
        binding: registry::Entry<'reg, R::Task>,
        incoming: entry::raw::Slot<'row, stream::Key, R::Incoming, 9, LIVE>,
        quota: [&mut u32; N],
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        'd: 'row,
        Queue: selected::Placement<'slot, 'd, Source = Target<'d, ID>>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy,
    {
        const {
            assert!(N <= 1);
        }
        let Completion {
            carrier,
            connection: conn,
            mode,
            report,
            ..
        } = native;
        let owner = *conn;
        let carrier = &mut **carrier;
        let mode = &mut **mode;
        let report = &mut **report;
        let key = incoming.key();
        let call = identify(owner, key);
        let mut output = unsafe { Output::empty(incoming, life::Outcome::Completed) };
        let error = 'unwritten: {
            let prepared;
            {
                let encoder = unsafe {
                    response::raw::Encoder::<_, M, _, conn::Id<'d, ID>, true>::new(
                        (&mut *carrier, key),
                        output.head(),
                        Some(id),
                        (
                            selected::Vacant::borrow::<Case>(&mut vacant),
                            Case::default(),
                        ),
                    )
                };
                match <Flat::Output as dispatch::Response<'d, 'd, Flat::Route, Infallible>>::consume(
                    complete, encoder,
                ) {
                    Ok(parts) => prepared = parts,
                    Err(error) => break 'unwritten error,
                }
            }
            let (writer, error) = 'unprepared: {
                let ready;
                let source;
                {
                    let prepared = prepared;
                    match prepared {
                        Ok(parts) => (ready, source) = parts,
                        Err(error) => break 'unprepared error,
                    }
                }
                'no_stream: {
                    {
                        let source = source;
                        match source {
                            Some(source) => drop(source.into_uninit()),
                            None => break 'no_stream,
                        }
                    }
                    let mut source = unsafe { vacant.assume_init::<Case>() };
                    if !LIVE {
                        source.target().reported();
                    }
                    let source = source.idle();
                    let (writer, progress) = ready.commit();
                    let progress =
                        progress.map(|step| step.map_break(|_| crate::conn::DataBlock::Egress));
                    return unsafe {
                        head::<_, _, _, _, _, _, _, 9, LIVE, false, true, true>(
                            output,
                            writer,
                            progress,
                            owner,
                            ControlFlow::Continue((source, binding, quota)),
                            mode,
                            report,
                        )
                    };
                }
                return unsafe {
                    Completion::<'_, 'd, ID, R, M, P, F>::finish(
                        output, ready, vacant, binding, quota, owner, mode, report,
                    )
                };
            };
            drop(output);
            let code = Completion::<'_, 'd, ID, R, M, P, F>::reject(
                vacant, binding, quota, owner, key, &error, mode, report,
            );
            if let Some(retired) = writer.reset::<event::Retirement>(code) {
                retired.release(mode, owner, cause::Staging::Reset);
            }
            call.retire(mode, life::Outcome::Rejected);
            return ControlTurn::idle();
        };
        drop(output);
        let code = Completion::<'_, 'd, ID, R, M, P, F>::reject(
            vacant, binding, quota, owner, key, &error, mode, report,
        );
        if let Some(retired) = carrier.streams().retire(key, code) {
            retired.release(mode, owner, cause::Staging::Reset);
        }
        call.retire(mode, life::Outcome::Rejected);
        ControlTurn::idle()
    }
}

impl<'d, ID, R, Flat, const ROUTE: usize, const N: usize> Terminal<'d, ID, R, Flat, ROUTE, N> for ()
where
    ID: Identity + 'd,
    R: Worker<'d, ID>,
    Flat: task::Place<'d, R, ROUTE, N>,
{
    unsafe fn complete<'slot, 'reg, 'row, Queue, M, P, F, const LIVE: bool>(
        native: &mut Completion<'_, 'd, ID, R, M, P, F>,
        vacant: selected::Vacant<'slot, 'd, Flat, Target<'d, ID>, Queue>,
        id: Id<'d>,
        complete: Flat::Output,
        binding: registry::Entry<'reg, R::Task>,
        incoming: entry::raw::Slot<'row, stream::Key, R::Incoming, 9, LIVE>,
        quota: [&mut u32; N],
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        'd: 'row,
        Queue: selected::Placement<'slot, 'd, Source = Target<'d, ID>>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy,
    {
        const {
            assert!(N <= 1);
        }
        let Completion {
            carrier,
            connection: conn,
            mode,
            report,
            ..
        } = native;
        let owner = *conn;
        let carrier = &mut **carrier;
        let mode = &mut **mode;
        let report = &mut **report;
        let key = incoming.key();
        let call = identify(owner, key);
        let mut output = unsafe { Output::empty(incoming, life::Outcome::Completed) };
        let encoder = unsafe {
            response::raw::Encoder::<_, M, (), conn::Id<'d, ID>, true>::new(
                (&mut *carrier, key),
                output.head(),
                Some(id),
                (),
            )
        };
        let prepared =
            match <Flat::Output as dispatch::Response<'d, 'd, Flat::Route, Infallible>>::consume(
                complete, encoder,
            ) {
                Ok(parts) => parts,
                Err(error) => {
                    drop(output);
                    let code = Completion::<'_, 'd, ID, R, M, P, F>::reject(
                        vacant, binding, quota, owner, key, &error, mode, report,
                    );
                    if let Some(retired) = carrier.streams().retire(key, code) {
                        retired.release(mode, owner, cause::Staging::Reset);
                    }
                    call.retire(mode, life::Outcome::Rejected);
                    return ControlTurn::idle();
                }
            };
        match prepared {
            Ok((ready, ())) => unsafe {
                Completion::<'_, 'd, ID, R, M, P, F>::finish(
                    output, ready, vacant, binding, quota, owner, mode, report,
                )
            },
            Err((writer, error)) => {
                drop(output);
                let code = Completion::<'_, 'd, ID, R, M, P, F>::reject(
                    vacant, binding, quota, owner, key, &error, mode, report,
                );
                if let Some(retired) = writer.reset::<event::Retirement>(code) {
                    retired.release(mode, owner, cause::Staging::Reset);
                }
                call.retire(mode, life::Outcome::Rejected);
                ControlTurn::idle()
            }
        }
    }
}

pub(in crate::server) fn reject<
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

/// # Safety
/// Every preceding request field and credit loan has ended. The original vacant
/// row owns the complete generated Status destination until publication.
pub(in crate::server) unsafe fn status<
    'd,
    I,
    Tag: Copy,
    C: Copy,
    F,
    E,
    M,
    const N: usize,
    const TASK: bool,
>(
    mut root: Vacancy<'_, stream::Key, I, N>,
    tag: Tag,
    code: Code,
    carrier: &Connection<'d, F, E>,
    limit: usize,
    mode: &mut M,
) where
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<C, stream::Key, Observer: Transitions>,
{
    const {
        assert!(mem::size_of::<I>() >= mem::size_of::<response::raw::Status<Tag>>());
        assert!(mem::align_of::<I>() >= mem::align_of::<response::raw::Status<Tag>>());
    }
    let blocked = carrier.queued() >= limit;
    let key = root.key();
    let pointer = root.as_mut_ptr().cast::<u8>();
    unsafe {
        pointer
            .byte_add(mem::offset_of!(response::raw::Status<Tag>, code))
            .cast::<Code>()
            .as_ptr()
            .write(code);
        pointer.cast::<Tag>().as_ptr().write(tag);
    }
    let mut entry = unsafe { root.assume_init() };
    entry.move_to_back(if blocked {
        Index::<N>::at::<4>()
    } else {
        Index::<N>::at::<0>()
    });
    if TASK {
        if let Some(observer) = mode.observer() {
            Transitions::transition(observer, key, Transition::ResponseReady);
        }
    }
}

pub(in crate::server) unsafe fn queue_status<
    'd,
    I,
    Tag: Copy,
    C: Copy,
    F,
    E,
    M,
    const N: usize,
    const TASK: bool,
>(
    requests: &mut Records<stream::Key, I, N>,
    carrier: &Connection<'d, F, E>,
    key: stream::Key,
    limit: usize,
    code: Code,
    tag: Tag,
    mode: &mut M,
) -> Result<(), numbers::ErrorCode>
where
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<C, stream::Key, Observer: Transitions>,
{
    let (root, ()) = requests.try_vacant(key, ()).map_err(rejected)?;
    unsafe { status::<_, _, C, _, _, _, N, TASK>(root, tag, code, carrier, limit, mode) };
    Ok(())
}

fn rejected(failure: Insert<stream::Key, ()>) -> numbers::ErrorCode {
    match failure {
        Insert::Full { .. } => numbers::ErrorCode::EnhanceYourCalm,
        Insert::Occupied { .. } | Insert::Excluded { .. } => numbers::ErrorCode::InternalError,
    }
}

pub struct Removed<'a, T> {
    pub(in crate::server::task) task: T,
    pub(in crate::server::task) borrow: PhantomData<&'a mut registry::Table>,
}

impl<T> Removed<'_, T> {
    pub fn task(&self) -> &T {
        &self.task
    }
}

impl<'brand, 'd, ID: Identity + 'd> Removed<'_, schedule::Id<'brand, 'd, ID>> {
    /// # Safety
    /// This removed task belongs to the initialized scope and its original quotas.
    pub unsafe fn cancel<Flat: task::Storage<'d>, M: life::Mode<conn::Id<'d, ID>, stream::Key>>(
        self,
        tasks: Pin<
            &mut scope::Scope<
                'brand,
                schedule::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
            >,
        >,
        quotas: &mut Flat::Quotas,
        call: exchange::Id<conn::Id<'d, ID>, stream::Key>,
        mode: &mut M,
    ) {
        let target = {
            let mut tasks = tasks;
            let mut entries = tasks.as_mut().scope();
            let entry = unsafe {
                depot::raw::Proof::<_, Initialized<()>>::new((
                    entries.as_mut(),
                    self.task.position(),
                ))
            }
            .into();
            let target = Flat::cancel(entry, quotas);
            drop(self);
            target
        };
        if target.unreported() {
            mode.observe(life::Event::TaskCancelled(call));
        }
    }
}

/// # Safety
/// The original row owns its final output and input loans; completed head/value are disjoint or moved before overlap.
/// Work and idle-header admissions retain this connection loan.
pub(in crate::server) unsafe fn execute<
    'row,
    'd,
    I,
    Q,
    C,
    Route,
    S,
    H,
    V,
    F,
    E,
    Owner: Copy,
    M,
    P,
    A,
    const N: usize,
    const LIVE: bool,
    const TASK: bool,
>(
    mut row: entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
    head: H,
    mut value: V,
    carrier: &mut Connection<'d, F, E>,
    owner: Owner,
    app: &S,
    storage: A,
    mode: &mut M,
    report: &mut P,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: OutputLayout<'d>,
    Q: route::Schema<Body = C>,
    C: flow::raw::Buffer<'d>,
    H: Borrow<RequestHead<Q>>,
    V: BorrowMut<<C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>>,
    Route: manifold::Route<S, Request = Q>,
    for<'v> Q: route::Project<
            'd,
            &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    for<'v> Route: manifold::Invoke<
            'd,
            S,
            &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: Diagnostics<Owner, M, E, TASK>,
    A: StreamSlot<Route::Stream<'d>>,
    A::Owner: Stored<'d, Owner>,
{
    use sark_core::{manifold::Invoke, request::Projection, route::Project};
    const {
        assert!(size_of::<I>() >= size_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
        assert!(align_of::<I>() >= align_of::<response::raw::HeadLayout<'d, I::HeadTag>>());
    }
    let key = row.key();
    let call = identify(owner, key);
    let dest = unsafe { response::raw::HeadLayout::<I::HeadTag>::head::<I>(row.as_mut_ptr()) };
    let mut target = response::Head::new(
        unsafe { slot::raw::Vacant::new(&mut *dest.as_ptr().cast::<mem::MaybeUninit<_>>()) },
        State::Complete(life::Outcome::Completed),
        response::Count::Pending,
    );
    let encoder = unsafe {
        response::raw::Encoder::<_, M, _, Owner, true>::new(
            (&mut *carrier, key),
            target.get_mut(),
            None,
            storage,
        )
    };
    let done = 'project: {
        let view = <Q::Head as Projection<Q>>::borrow::<storage::Bytes>(Borrow::borrow(&head));
        let error = match <Q as Project<
            'd,
            &mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >>::try_view(&view, BorrowMut::borrow_mut(&mut value))
        {
            Ok(request) => {
                break 'project <_ as dispatch::Response<'_, 'd, Route, Infallible>>::consume(
                    <Route as Invoke<
                        'd,
                        S,
                        &mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
                        Infallible,
                    >>::invoke(request, app),
                    encoder,
                );
            }
            Err(error) => error,
        };
        drop(encoder);
        drop(view);
        if TASK {
            drop(head);
            drop(error);
            drop(value);
            drop(target);
            drop(row.into_uninit());
        } else {
            let vacant = row.into_uninit();
            drop(head);
            drop(error);
            drop(value);
            drop(target);
            drop(vacant);
        }
        reject::<_, _, _, _, TASK>(carrier, call, numbers::ErrorCode::InternalError, mode);
        return ControlTurn::idle();
    };
    drop(head);
    drop(value);
    drop(target.into_uninit());
    let output = unsafe { Output::initialized(row) };
    let (prepared, stored) = match done {
        Ok(Ok(parts)) => parts,
        Ok(Err((writer, error))) => {
            return unsafe {
                self::head::<_, _, _, _, _, _, Infallible, N, LIVE, false, TASK, false>(
                    output,
                    writer,
                    Err(error),
                    owner,
                    ControlFlow::Break(life::Outcome::Completed),
                    mode,
                    report,
                )
            };
        }
        Err(error) => {
            drop(output);
            let code = error.code();
            let error = report.failure(mode, call, error);
            reject::<_, _, _, _, TASK>(carrier, call, code, mode);
            drop(error);
            return ControlTurn::idle();
        }
    };
    unsafe {
        commit::<_, _, _, _, _, _, _, N, LIVE, false, TASK>(
            output,
            prepared,
            stored,
            owner,
            life::Outcome::Completed,
            mode,
            report,
        )
    }
}

/// # Safety
/// Input fields are the original disjoint prefix layout when TASK, or are
/// moved before the output overlaps them when !TASK. The output is admitted.
unsafe fn complete_buffered<
    'row,
    'value,
    'd,
    I,
    Q,
    C,
    Route,
    S,
    H,
    F,
    E,
    Owner: Copy,
    M,
    P,
    A,
    const N: usize,
    const LIVE: bool,
    const TASK: bool,
>(
    row: entry::raw::Slot<'row, stream::Key, I, N, LIVE>,
    head: H,
    body: slot::Occupied<
        'value,
        flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered, C::Parts>,
    >,
    carrier: &mut Connection<'d, F, E>,
    owner: Owner,
    app: &S,
    storage: A,
    mode: &mut M,
    report: &mut P,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: OutputLayout<'d>,
    Q: route::Schema<Body = C>,
    C: flow::raw::Buffer<'d>,
    H: Borrow<RequestHead<Q>>,
    Route: manifold::Route<S, Request = Q>,
    for<'v> Q: route::Project<
            'd,
            &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    for<'v> Route: manifold::Invoke<
            'd,
            S,
            &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: Diagnostics<Owner, M, E, TASK>,
    A: StreamSlot<Route::Stream<'d>>,
    A::Owner: Stored<'d, Owner>,
{
    let call = identify(owner, row.key());
    let value = match flow::raw::Receiver::complete(body) {
        Ok(value) => value,
        Err(rejected) => {
            let (body, _error) = rejected.into_parts();
            let code = ErrorCode::RefusedStream;
            if TASK {
                drop(head);
                drop(body);
                drop(row.into_uninit());
            } else {
                let vacant = row.into_uninit();
                drop(head);
                drop(body);
                drop(vacant);
            }
            drop(storage);
            reject::<_, _, _, _, TASK>(carrier, call, code, mode);
            return ControlTurn::idle();
        }
    };
    if TASK {
        unsafe {
            execute::<I, Q, C, Route, S, _, _, F, E, Owner, M, P, A, N, LIVE, TASK>(
                row, head, value, carrier, owner, app, storage, mode, report,
            )
        }
    } else {
        let value: <C as flow::raw::Buffer<'d>>::Output<Infallible, Infallible> = value.into();
        unsafe {
            execute::<I, Q, C, Route, S, _, _, F, E, Owner, M, P, A, N, LIVE, TASK>(
                row, head, value, carrier, owner, app, storage, mode, report,
            )
        }
    }
}

unsafe fn start_buffered<
    'row,
    'value,
    'turn,
    'd,
    I,
    Tag: Copy,
    Prefix,
    Q,
    C,
    Route,
    S,
    F,
    E,
    O,
    Owner: Copy,
    M,
    P,
    A,
    const N: usize,
    const TASK: bool,
>(
    row: Vacancy<'row, stream::Key, I, N>,
    mut vacant: credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
    head: RequestHead<Q>,
    start: admit::Start,
    [open_tag, ready]: [Tag; 2],
    ledger: &mut credit::raw::Ledger<'_, O>,
    run: Option<app::Lease<'turn, 'd>>,
    limits: server::Config,
    carrier: &mut Connection<'d, F, E>,
    owner: Owner,
    app: &S,
    storage: A,
    mode: &mut M,
    report: &mut P,
) -> ControlTurn<crate::conn::DataBlock>
where
    I: OutputLayout<'d>,
    Q: route::Schema<Body = C>,
    C: flow::raw::Buffer<'d>,
    O: credit::Origin,
    Route: manifold::Route<S, Request = Q>,
    for<'v> Q: route::Project<
            'd,
            &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    for<'v> Route: manifold::Invoke<
            'd,
            S,
            &'v mut <C as flow::raw::Codec<'d>>::Output<Infallible, Infallible>,
            Infallible,
        >,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: Diagnostics<Owner, M, E, TASK>,
    A: StreamSlot<Route::Stream<'d>>,
    A::Owner: Stored<'d, Owner>,
{
    const {
        assert!(
            size_of::<I>()
                >= size_of::<
                    incoming::raw::Buffered<
                        Tag,
                        RequestHead<Q>,
                        flow::raw::Receiver<'d, C, Infallible, Infallible>,
                        Prefix,
                    >,
                >()
        );
        assert!(
            align_of::<I>()
                >= align_of::<
                    incoming::raw::Buffered<
                        Tag,
                        RequestHead<Q>,
                        flow::raw::Receiver<'d, C, Infallible, Infallible>,
                        Prefix,
                    >,
                >()
        );
        assert!(
            size_of::<I>()
                >= size_of::<
                    incoming::raw::Buffered<
                        Tag,
                        RequestHead<Q>,
                        flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
                        Prefix,
                    >,
                >()
        );
        assert!(
            align_of::<I>()
                >= align_of::<
                    incoming::raw::Buffered<
                        Tag,
                        RequestHead<Q>,
                        flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
                        Prefix,
                    >,
                >()
        );
        assert!(
            size_of::<I>()
                >= size_of::<
                    incoming::raw::Buffered<
                        Tag,
                        RequestHead<Q>,
                        flow::raw::Receiver<
                            'd,
                            C,
                            Infallible,
                            Infallible,
                            admit::Buffered,
                            C::Parts,
                        >,
                        Prefix,
                    >,
                >()
        );
        assert!(
            align_of::<I>()
                >= align_of::<
                    incoming::raw::Buffered<
                        Tag,
                        RequestHead<Q>,
                        flow::raw::Receiver<
                            'd,
                            C,
                            Infallible,
                            Infallible,
                            admit::Buffered,
                            C::Parts,
                        >,
                        Prefix,
                    >,
                >()
        );
        assert!(
            offset_of!(incoming::raw::Buffered<Tag,RequestHead<Q>,flow::raw::Receiver<'d,C,Infallible,Infallible,admit::Buffered>,Prefix>,body)
                == offset_of!(incoming::raw::Buffered<Tag,RequestHead<Q>,flow::raw::Receiver<'d,C,Infallible,Infallible,admit::Buffered,C::Parts>,Prefix>,body)
        );
        if TASK {
            assert!(size_of::<Prefix>() == size_of::<response::Head<'d>>());
            assert!(align_of::<Prefix>() == align_of::<response::Head<'d>>());
            assert!(
                offset_of!(incoming::raw::Buffered<Tag,RequestHead<Q>,flow::raw::Receiver<'d,C,Infallible,Infallible>,Prefix>,prefix)
                    == offset_of!(response::raw::HeadLayout<'d, I::HeadTag>, head)
            );
        } else {
            assert!(size_of::<Prefix>() == 0);
        }
    }
    let track = match start {
        admit::Start::Open(track) => {
            let target = vacant.as_mut_ptr().cast::<incoming::raw::Buffered<
                Tag,
                RequestHead<Q>,
                flow::raw::Receiver<'d, C, Infallible, Infallible>,
                Prefix,
            >>();
            let body = flow::raw::Receiver::start(
                unsafe {
                    slot::raw::Vacant::new(
                        &mut *ptr::addr_of_mut!((*target.as_ptr()).body)
                            .cast::<mem::MaybeUninit<flow::raw::Receiver<'d, C, Infallible, Infallible>>>(),
                    )
                },
                Default::default(),
                track,
            );
            drop(body.into_uninit());
            unsafe {
                ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
                ptr::addr_of_mut!((*target.as_ptr()).tag).write(open_tag);
            }
            drop(vacant);
            drop(unsafe { row.assume_init() });
            drop(run);
            drop(storage);
            return ControlTurn::idle();
        }
        admit::Start::Finished(track) => track,
    };
    let call = identify(owner, row.key());
    let target = vacant.as_mut_ptr().cast::<incoming::raw::Buffered<
        Tag,
        RequestHead<Q>,
        flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
        Prefix,
    >>();
    let body = unsafe {
        slot::raw::Vacant::new(
            &mut *ptr::addr_of_mut!((*target.as_ptr()).body).cast::<mem::MaybeUninit<
                flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
            >>(),
        )
    }
    .insert(track.into());
    drop(body.into_uninit());
    let body = unsafe {
        vacant.project(NonNull::new_unchecked(ptr::addr_of_mut!(
            (*target.as_ptr()).body
        )))
    };
    let mut evidence = mode.body(call);
    let body = body.admit(ledger, &mut evidence);
    credit::Mutation::BuildReady.record(&mut evidence);
    drop(evidence);
    if carrier.queued() < limits.max_outbound_bytes && carrier.streams().headers().is_ready() {
        if let Some(run) = run {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::ResponseReady);
            }
            let _permit = run.commit();
            return unsafe {
                complete_buffered::<I, Q, C, Route, S, _, F, E, Owner, M, P, A, N, false, TASK>(
                    row, head, body, carrier, owner, app, storage, mode, report,
                )
            };
        }
    }
    drop(run);
    drop(body.into_uninit());
    let target = target.cast::<incoming::raw::Buffered<
        Tag,
        RequestHead<Q>,
        flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered, C::Parts>,
        Prefix,
    >>();
    unsafe {
        ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
        ptr::addr_of_mut!((*target.as_ptr()).tag).write(ready);
    }
    let mut row = unsafe { row.assume_init() };
    row.move_to_back(if carrier.queued() >= limits.max_outbound_bytes {
        Index::at::<4>()
    } else {
        Index::at::<0>()
    });
    if let Some(observer) = mode.observer() {
        Transitions::transition(observer, call.stream(), Transition::ResponseReady);
    }
    drop(storage);
    ControlTurn::idle()
}

/// # Safety
/// The single original row has the selected Buffered<Tag,ParsedHead<Q>,B,Prefix>.
/// Prefix is () for Sync or the existing uninitialized disjoint output for TASK.
pub(in crate::server) unsafe fn guard<
    'row,
    'value,
    'd,
    I,
    Q,
    B,
    Prefix,
    Tag: Copy,
    G,
    S,
    O,
    F,
    E,
    Owner: Copy,
    M,
    P,
    const N: usize,
    const TASK: bool,
    const LOCAL: bool,
    const DUPLEX: bool,
>(
    selected: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, N>>, O>,
    method: &Method,
    app: &S,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F, E>,
    owner: Owner,
    mode: &mut M,
    report: &mut P,
) -> Result<
    credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, N>>, O>,
    ControlFlow<numbers::ErrorCode>,
>
where
    I: OutputLayout<'d>,
    Q: route::Schema,
    Q::Head: request::Read<Q>,
    B: response::raw::Guarded,
    G: guard::Guard<S>,
    O: credit::Origin,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: Diagnostics<Owner, M, E, TASK>,
{
    let mut root = mem::ManuallyDrop::new(selected.into_uninit());
    let mut loan = root.reborrow();
    let metadata = loan.as_mut_ptr().cast::<Entry<'row, stream::Key, I, N>>();
    let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() };
    let (head, body) = if DUPLEX {
        let product = pointer.cast::<response::raw::Duplex<'d, Tag, ParsedHead<Q>, B>>();
        unsafe {
            (
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).head)),
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).body)),
            )
        }
    } else {
        let product = pointer.cast::<incoming::raw::Buffered<Tag, ParsedHead<Q>, B, Prefix>>();
        unsafe {
            (
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).head)),
                NonNull::new_unchecked(ptr::addr_of_mut!((*product.as_ptr()).body)),
            )
        }
    };
    let body = unsafe { loan.project(body).into_slot() };
    let head = unsafe {
        slot::raw::Vacant::new(&mut *head.as_ptr().cast::<mem::MaybeUninit<ParsedHead<Q>>>())
            .assume_init()
    };
    let mut head = mem::ManuallyDrop::new(head);
    let head_ptr = NonNull::from(&mut *head);
    'checked: {
        let borrowed = head.owner().borrow();
        let guarded = guard::Head::from_parts(
            method,
            borrowed.form(),
            Some(borrowed.path()),
            borrowed.authority(),
        );
        let reply = match G::check::<Infallible>(guarded, app) {
            ControlFlow::Continue(()) => break 'checked,
            ControlFlow::Break(reply) => reply,
        };
        let row = unsafe { metadata.as_ptr().read() };
        return Err(unsafe {
            denied::<_, _, _, _, _, _, _, _, _, _, N, true, TASK, LOCAL>(
                row, head_ptr, body, reply, ledger, carrier, owner, mode, report,
            )
        });
    }
    drop(mem::ManuallyDrop::into_inner(head).into_uninit());
    drop(body.into_uninit());
    let mut root = mem::ManuallyDrop::into_inner(root);
    let metadata = root.as_mut_ptr().cast::<Entry<'row, stream::Key, I, N>>();
    Ok(unsafe { root.project(metadata) })
}

/// # Safety
/// The two tags name the original Buffered products in this row.
/// Prefix is () or MaybeUninit<Head>; neither contains an initialized value.
unsafe fn initialize_buffered<'row, 'value, 'd, I, Tag: Copy, H, Prefix, C, O, const N: usize>(
    row: Vacancy<'row, stream::Key, I, N>,
    mut vacant: credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
    head: H,
    start: admit::Start,
    [open, finished]: [Tag; 2],
    lane: Index<N>,
) where
    C: flow::raw::Buffer<'d>,
    O: credit::Origin,
{
    const {
        assert!(
            size_of::<I>()
                >= size_of::<
                    incoming::raw::Buffered<
                        Tag,
                        H,
                        flow::raw::Receiver<'d, C, Infallible, Infallible>,
                        Prefix,
                    >,
                >()
        );
        assert!(
            align_of::<I>()
                >= align_of::<
                    incoming::raw::Buffered<
                        Tag,
                        H,
                        flow::raw::Receiver<'d, C, Infallible, Infallible>,
                        Prefix,
                    >,
                >()
        );
        assert!(
            size_of::<I>()
                >= size_of::<
                    incoming::raw::Buffered<
                        Tag,
                        H,
                        flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
                        Prefix,
                    >,
                >()
        );
        assert!(
            align_of::<I>()
                >= align_of::<
                    incoming::raw::Buffered<
                        Tag,
                        H,
                        flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
                        Prefix,
                    >,
                >()
        );
    }
    match start {
        admit::Start::Open(track) => {
            let target = vacant.as_mut_ptr().cast::<incoming::raw::Buffered<
                Tag,
                H,
                flow::raw::Receiver<'d, C, Infallible, Infallible>,
                Prefix,
            >>();
            let body = flow::raw::Receiver::start(
                unsafe {
                    slot::raw::Vacant::new(
                        &mut *ptr::addr_of_mut!((*target.as_ptr()).body)
                            .cast::<mem::MaybeUninit<flow::raw::Receiver<'d, C, Infallible, Infallible>>>(),
                    )
                },
                Default::default(),
                track,
            );
            drop(body.into_uninit());
            unsafe {
                ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
                ptr::addr_of_mut!((*target.as_ptr()).tag).write(open);
            }
        }
        admit::Start::Finished(track) => {
            let target = vacant.as_mut_ptr().cast::<incoming::raw::Buffered<
                Tag,
                H,
                flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
                Prefix,
            >>();
            let body = unsafe {
                slot::raw::Vacant::new(
                    &mut *ptr::addr_of_mut!((*target.as_ptr()).body).cast::<mem::MaybeUninit<
                        flow::raw::Receiver<'d, C, Infallible, Infallible, admit::Buffered>,
                    >>(),
                )
            }
            .insert(track.into());
            drop(body.into_uninit());
            unsafe {
                ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
                ptr::addr_of_mut!((*target.as_ptr()).tag).write(finished);
            }
        }
    }
    drop(vacant);
    unsafe { row.assume_init() }.move_to_back(lane);
}

unsafe fn initial_guard<
    'row,
    'value,
    'd,
    I,
    Q,
    G,
    S,
    O,
    F,
    E,
    Owner: Copy,
    M,
    P,
    const N: usize,
    const TASK: bool,
>(
    row: Vacancy<'row, stream::Key, I, N>,
    vacant: credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
    head: ParsedHead<Q>,
    method: &Method,
    app: &S,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F, E>,
    owner: Owner,
    mode: &mut M,
    report: &mut P,
) -> Result<
    (
        Vacancy<'row, stream::Key, I, N>,
        credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
        RequestHead<Q>,
    ),
    ControlFlow<numbers::ErrorCode>,
>
where
    I: OutputLayout<'d>,
    Q: route::Schema,
    Q::Head: request::Read<Q>,
    G: guard::Guard<S>,
    O: credit::Origin,
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: Diagnostics<Owner, M, E, TASK>,
{
    let mut head = mem::ManuallyDrop::new(head);
    let head_ptr = NonNull::from(&mut *head);
    'checked: {
        let borrowed = head.owner().borrow();
        let check = guard::Head::from_parts(
            method,
            borrowed.form(),
            Some(borrowed.path()),
            borrowed.authority(),
        );
        let reply = match G::check::<Infallible>(check, app) {
            ControlFlow::Continue(()) => break 'checked,
            ControlFlow::Break(reply) => reply,
        };
        let mut vacant = mem::ManuallyDrop::new(vacant);
        let mut loan = vacant.reborrow();
        let unit = loan.as_mut_ptr().cast::<()>();
        let body = unsafe { loan.project(unit).into_slot() };
        return Err(unsafe {
            denied::<_, _, _, _, _, _, _, _, _, _, N, false, TASK, false>(
                row, head_ptr, body, reply, ledger, carrier, owner, mode, report,
            )
        });
    }
    let head = mem::ManuallyDrop::into_inner(head);
    let head = <Q::Head as request::Read<Q>>::project(head);
    Ok((row, vacant, head))
}

unsafe fn project_request<'row, 'value, 'd, I, Q, B, Prefix, Tag: Copy, O, const N: usize>(
    mut selected: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, N>>, O>,
    next: Tag,
) -> credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, N>>, O>
where
    Q: route::Schema,
    Q::Head: request::Read<Q>,
    O: credit::Origin,
{
    const {
        assert!(
            size_of::<I>() >= size_of::<incoming::raw::Buffered<Tag, RequestHead<Q>, B, Prefix>>()
        );
        assert!(
            align_of::<I>()
                >= align_of::<incoming::raw::Buffered<Tag, RequestHead<Q>, B, Prefix>>()
        );
        assert!(
            offset_of!(incoming::raw::Buffered<Tag,ParsedHead<Q>,B,Prefix>,prefix)
                == offset_of!(incoming::raw::Buffered<Tag,RequestHead<Q>,B,Prefix>,prefix)
        );
    }
    let metadata = selected.as_mut_ptr();
    let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() };
    let old = pointer.cast::<incoming::raw::Buffered<Tag, ParsedHead<Q>, B, Prefix>>();
    let target = pointer.cast::<incoming::raw::Buffered<Tag, RequestHead<Q>, B, Prefix>>();
    let head = unsafe { ptr::addr_of!((*old.as_ptr()).head).read() };
    let head = <Q::Head as request::Read<Q>>::project(head);
    unsafe {
        ptr::copy(
            ptr::addr_of!((*old.as_ptr()).body),
            ptr::addr_of_mut!((*target.as_ptr()).body),
            1,
        );
        ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
        ptr::addr_of_mut!((*target.as_ptr()).tag).write(next);
    }
    selected
}

unsafe fn admit<
    'row,
    'task,
    'brand,
    'env,
    'd,
    ID,
    I,
    Request,
    Flat,
    Case,
    Future,
    S,
    K,
    F,
    M,
    const TOTAL: usize,
    const INDEX: usize,
    const QUOTA: usize,
    const LIVE: bool,
>(
    row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    request: Request,
    id: Id<'d>,
    carrier: &mut Connection<'d, F>,
    owner: conn::Id<'d, ID>,
    parent: ready::Target<'d>,
    registry: &mut registry::Table,
    index: &mut direct::Table<stream::Key, schedule::Id<'brand, 'd, ID>>,
    tasks: Pin<
        &'task mut scope::Scope<
            'brand,
            schedule::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
        >,
    >,
    quotas: &mut [u32; TOTAL],
    tag: Case,
    maker: &K,
    app: &&'env S,
    timer: &Timer<'d>,
    mode: &mut M,
) -> ControlTurn<crate::conn::DataBlock>
where
    'd: 'env,
    ID: Identity + 'd,
    Flat: task::Storage<'d, Quotas = [u32; TOTAL]>,
    Case: Copy + selected::Variant<Flat, Value = selected::Future<Case, Future, Id<'d>>>,
    Future: Fiber<'d>,
    K: Copy + FnOnce((Request, &'env S, Timer<'d>)) -> Future,
    F: rules::Policy,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
{
    use dope::core::driver::schedule::ready::task::Error;

    const {
        assert!(QUOTA <= 1);
        assert!(QUOTA == 0 || INDEX < TOTAL);
    }
    let key = row.key();
    let call = identify(owner, key);
    if let Some(observer) = mode.observer() {
        Transitions::transition(observer, call.stream(), Transition::HandlerStarted);
    }
    let binding = match registry.vacant(index, key) {
        Ok(binding) => binding,
        Err(error) => {
            reset::<ID, Flat, _, _>(
                carrier,
                owner,
                key,
                error.code(),
                registry,
                index,
                tasks,
                quotas,
                mode,
            );
            drop(request);
            drop(row.into_uninit());
            return ControlTurn::idle();
        }
    };
    let admitted = if QUOTA != 0 && quotas[INDEX] == 0 {
        Err(queue::Error::Task(Error::Capacity {
            requested: NonZero::<usize>::MIN,
            available: 0,
        }))
    } else {
        tasks
            .scope()
            .into_admission(owner::Owner::from(owner), parent.into())
    };
    match admitted {
        Ok(admitted) => {
            let target = binding.target();
            let (id, state) = admitted.start(tag, *maker, (request, *app, *timer), id, target);
            Return::return_item(state, ());
            if QUOTA != 0 {
                quotas[INDEX] -= 1;
            }
            drop(binding.insert(id));
            mode.observe(life::Event::TaskAdmitted(call));
        }
        Err(error) => {
            drop(request);
            drop(binding);
            let code = ErrorCode::from(task::Error::Admission(error).rejection());
            reject::<_, _, _, _, true>(carrier, call, code, mode);
        }
    }
    drop(row.into_uninit());
    ControlTurn::idle()
}

fn reset<'brand, 'd, ID, Flat, F, M>(
    carrier: &mut Connection<'d, F>,
    owner: conn::Id<'d, ID>,
    key: stream::Key,
    code: numbers::ErrorCode,
    registry: &mut registry::Table,
    index: &mut direct::Table<stream::Key, schedule::Id<'brand, 'd, ID>>,
    tasks: Pin<
        &mut scope::Scope<'brand, schedule::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>>,
    >,
    quotas: &mut Flat::Quotas,
    mode: &mut M,
) where
    ID: Identity + 'd,
    F: rules::Policy,
    Flat: task::Storage<'d>,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
{
    let call = identify(owner, key);
    response::raw::retire::<_, _, _, _, true, false>(carrier, owner, key, mode, code);
    if let Some(task) = registry.take_stream(index, key) {
        unsafe { task.cancel::<Flat, M>(tasks, quotas, call, mode) };
    }
    call.retire(mode, life::Outcome::Rejected);
}

unsafe fn release_request<'row, 'value, 'd, I, B, O, Owner: Copy, M, const LIVE: bool>(
    row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    value: credit::raw::Loan<slot::Occupied<'value, B>, O>,
    ledger: &mut credit::raw::Ledger<'_, O>,
    owner: Owner,
    mode: &mut M,
) -> Result<(), credit::Error>
where
    B: body::Release,
    O: credit::Origin,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
{
    let call = identify(owner, row.key());
    let vacant = row.into_uninit();
    let result = value.release().try_abandon(ledger, &mut mode.body(call));
    drop(vacant);
    result
}

unsafe fn open_result<'row, 'value, 'brand, 'd, ID, I, Flat, C, B, O, F, M, const LIVE: bool>(
    row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
    value: credit::raw::Loan<slot::Occupied<'value, B>, O>,
    progress: Poll<Result<(), C::Error>>,
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F>,
    owner: conn::Id<'d, ID>,
    registry: &mut registry::Table,
    index: &mut direct::Table<stream::Key, schedule::Id<'brand, 'd, ID>>,
    tasks: Pin<
        &mut scope::Scope<'brand, schedule::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>>,
    >,
    quotas: &mut Flat::Quotas,
    mode: &mut M,
) where
    ID: Identity + 'd,
    O: credit::Origin,
    B: body::Release,
    C: flow::raw::Codec<'d>,
    F: rules::Policy,
    Flat: task::Storage<'d>,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
{
    match progress {
        Poll::Pending => {
            drop(value.into_uninit());
            let mut row = unsafe { row.assume_init() };
            row.move_to_back(Index::at::<7>());
        }
        Poll::Ready(Ok(())) => {
            drop(value.into_uninit());
            unsafe { row.assume_init() }.unlink::<false>();
        }
        Poll::Ready(Err(error)) => {
            let key = row.key();
            M::diagnostic(mode, &error);
            let code = ErrorCode::from(C::reject(&error));
            let code = match unsafe { release_request(row, value, ledger, owner, mode) } {
                Ok(()) => code,
                Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
            };
            reset::<ID, Flat, _, _>(
                carrier, owner, key, code, registry, index, tasks, quotas, mode,
            );
            drop(error);
        }
    }
}

unsafe fn start_async<
    'row,
    'value,
    'task,
    'brand,
    'env,
    'd,
    ID,
    R,
    Q,
    C,
    Tag: Copy,
    O,
    Flat,
    Case,
    Future,
    S,
    K,
    F,
    M,
    const TOTAL: usize,
    const INDEX: usize,
    const QUOTA: usize,
>(
    row: Vacancy<'row, stream::Key, R::Incoming, 9>,
    mut vacant: credit::raw::Loan<slot::raw::Vacant<'value, R::Incoming>, O>,
    fields: Q::Fields,
    id: Id<'d>,
    start: admit::Start,
    [open_tag, done_tag, code_tag]: [Tag; 3],
    ledger: &mut credit::raw::Ledger<'_, O>,
    carrier: &mut Connection<'d, F>,
    owner: conn::Id<'d, ID>,
    parent: ready::Target<'d>,
    registry: &mut registry::Table,
    index: &mut direct::Table<stream::Key, schedule::Id<'brand, 'd, ID>>,
    tasks: Pin<
        &'task mut scope::Scope<
            'brand,
            schedule::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
        >,
    >,
    quotas: &mut [u32; TOTAL],
    tag: Case,
    maker: &K,
    app: &&'env S,
    timer: &Timer<'d>,
    mode: &mut M,
    limits: server::Config,
) -> ControlTurn<crate::conn::DataBlock>
where
    'd: 'env,
    ID: Identity + 'd,
    R: Cases<'d, ID>,
    O: credit::Origin,
    Q: route::Own<'d, Infallible, Infallible, Codec = C>,
    C: flow::raw::Codec<'d>,
    Flat: task::Storage<'d, Quotas = [u32; TOTAL]>,
    Case: Copy + selected::Variant<Flat, Value = selected::Future<Case, Future, Id<'d>>>,
    Future: Fiber<'d>,
    K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
    F: rules::Policy,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
{
    let result = {
        let result = unsafe {
            Product::<'d, Tag, Q, admit::Open>::initialize(
                &mut vacant,
                fields,
                id,
                start,
                [open_tag, done_tag],
            )
        };
        match result {
            Ok(ControlFlow::Continue(value)) => {
                drop(value.into_uninit());
                Ok(())
            }
            Ok(ControlFlow::Break(value)) => {
                return unsafe {
                    R::finished::<
                        Q,
                        C,
                        Tag,
                        O,
                        Flat,
                        Case,
                        Future,
                        S,
                        K,
                        F,
                        M,
                        TOTAL,
                        INDEX,
                        QUOTA,
                        false,
                    >(
                        row,
                        value,
                        ledger,
                        body::DEFAULT_BUILD_STEP_BUDGET,
                        carrier,
                        owner,
                        parent,
                        registry,
                        index,
                        tasks,
                        quotas,
                        tag,
                        maker,
                        app,
                        timer,
                        mode,
                    )
                };
            }
            Err(error) => Err(error),
        }
    };
    drop(vacant);
    match result {
        Ok(()) => drop(unsafe { row.assume_init() }),
        Err(error) => unsafe {
            status::<R::Incoming, Tag, conn::Id<'d, ID>, _, _, _, 9, true>(
                row,
                code_tag,
                error.status(),
                carrier,
                limits.max_outbound_bytes,
                mode,
            )
        },
    }
    ControlTurn::idle()
}

unsafe fn seed_request<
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
    limits: server::Config,
    mode: &mut M,
    report: &mut P,
) -> Result<
    Option<credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, 9>>, O>>,
    numbers::ErrorCode,
>
where
    I: OutputLayout<'d>,
    Q: route::Own<'d, Infallible, Infallible, Codec = C>,
    Q::Head: request::Read<Q>,
    C: flow::raw::Codec<'d>,
    C::SeedError: Into<BranchError<C::InitError, C::JoinError>>,
    G: guard::Guard<S>,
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
            guard::<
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
            guard::<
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
    let head = <Q::Head as request::Read<Q>>::project(head);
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
    let fields = match Q::fields(<Q::Head as request::Projection<Q>>::retain(head), id) {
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
                        status::<I, Tag, Owner, _, _, _, 9, true>(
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
                        status::<I, Tag, Owner, _, _, _, 9, true>(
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

unsafe fn initialize_duplex<'d, I, H, Tag: Copy, F, Owner: Copy, M, const GUARDED: bool>(
    mut row: Vacancy<'_, stream::Key, I, 9>,
    head: H,
    length: Option<usize>,
    boundary: Boundary,
    [open, finished]: [Tag; 2],
    carrier: &Connection<'d, F>,
    limits: server::Config,
    mode: &mut M,
) where
    F: rules::Policy,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
{
    type Product<'d, Tag, H> = response::raw::Duplex<'d, Tag, H, event::Buf<'d>>;
    const {
        assert!(size_of::<I>() >= size_of::<Product<'d, Tag, H>>());
        assert!(align_of::<I>() >= align_of::<Product<'d, Tag, H>>());
    }
    let key = row.key();
    let pointer = row.as_mut_ptr().cast::<Product<'d, Tag, H>>().as_ptr();
    unsafe {
        ptr::addr_of_mut!((*pointer).head).write(head);
        ptr::addr_of_mut!((*pointer).content_length).write(length);
        ptr::addr_of_mut!((*pointer).body).write(event::Buf::new());
        ptr::addr_of_mut!((*pointer).tag).write(match boundary {
            Boundary::More => open,
            Boundary::End => finished,
        });
    }
    let mut row = unsafe { row.assume_init() };
    let lane = if GUARDED {
        Index::at::<8>()
    } else if carrier.queued() >= limits.max_outbound_bytes {
        Index::at::<4>()
    } else {
        Index::at::<0>()
    };
    row.move_to_back(lane);
    if !GUARDED {
        if let Some(observer) = mode.observer() {
            Transitions::transition(observer, key, Transition::ResponseReady);
        }
    }
}

pub struct Completion<'a, 'd, ID: Identity + 'd, R: Worker<'d, ID>, M, P, F: rules::Policy> {
    pub(in crate::server::task) connection: conn::Id<'d, ID>,
    pub(in crate::server::task) carrier: &'a mut Connection<'d, F>,
    pub(in crate::server::task) mode: &'a mut M,
    pub(in crate::server::task) report: &'a mut P,
    pub(in crate::server::task) application: PhantomData<*const R>,
}

impl<'a, 'd, ID, R, M, P, F> Completion<'a, 'd, ID, R, M, P, F>
where
    ID: Identity + 'd,
    R: Worker<'d, ID>,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    F: rules::Policy,
{
    /// # Safety
    /// The original row owns the selected Fixed value after task retirement.
    pub unsafe fn write_fixed<
        'row,
        Flat,
        Tag: Copy,
        const ROUTE: usize,
        const N: usize,
        const LIVE: bool,
    >(
        mut row: entry::raw::Slot<'row, stream::Key, R::Incoming, 9, LIVE>,
        carrier: &mut Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        'd: 'row,
        Flat: task::Place<'d, R, ROUTE, N>,
        Flat::Output: dispatch::Response<'d, 'd, Flat::Route, Infallible, Stream = dispatch::Never>,
    {
        if !carrier.streams().headers().is_ready() {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress)
                .apply(unsafe { row.assume_init() });
        }
        let pointer = row
            .as_mut_ptr()
            .cast::<task::Fixed<'d, Tag, Flat::Output>>()
            .as_ptr();
        let id = unsafe { ptr::addr_of!((*pointer).id).read() };
        let complete = unsafe { ptr::addr_of!((*pointer).output).read() };
        unsafe {
            Self::complete::<Flat, ROUTE, N, LIVE>(row, id, complete, carrier, owner, mode, report)
        }
    }

    /// # Safety
    /// The exact original row has no remaining input or previous output owner.
    pub(in crate::server::task) unsafe fn complete<
        'row,
        Flat,
        const ROUTE: usize,
        const N: usize,
        const LIVE: bool,
    >(
        row: entry::raw::Slot<'row, stream::Key, R::Incoming, 9, LIVE>,
        id: Id<'d>,
        value: Flat::Output,
        carrier: &mut Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        Flat: task::Place<'d, R, ROUTE, N>,
        Flat::Output: dispatch::Response<'d, 'd, Flat::Route, Infallible, Stream = dispatch::Never>,
    {
        use dispatch::Response;
        let key = row.key();
        let call = identify(owner, key);
        let mut output = unsafe { Output::empty(row, life::Outcome::Completed) };
        let encoder = unsafe {
            response::raw::Encoder::<_, M, (), conn::Id<'d, ID>, true>::new(
                (&mut *carrier, key),
                output.head(),
                Some(id),
                (),
            )
        };
        let (prepared, ()) =
            match <Flat::Output as Response<'d, 'd, Flat::Route, Infallible>>::consume(
                value, encoder,
            ) {
                Ok(Ok(parts)) => parts,
                Ok(Err((writer, error))) => {
                    return unsafe {
                        head::<_, _, _, _, _, _, Infallible, 9, LIVE, false, true, false>(
                            output,
                            writer,
                            Err(error),
                            owner,
                            ControlFlow::Break(life::Outcome::Completed),
                            mode,
                            report,
                        )
                    };
                }
                Err(error) => {
                    drop(output);
                    let code = error.code();
                    respond(mode, call, &error, report);
                    reject::<_, _, _, _, true>(carrier, call, code, mode);
                    return ControlTurn::idle();
                }
            };
        unsafe {
            commit::<_, _, _, _, _, _, _, 9, LIVE, false, true>(
                output,
                prepared,
                (),
                owner,
                life::Outcome::Completed,
                mode,
                report,
            )
        }
    }

    fn reject<'slot, 'reg, Flat, Queue, const N: usize>(
        vacant: selected::Vacant<'slot, 'd, Flat, Target<'d, ID>, Queue>,
        binding: registry::Entry<'reg, R::Task>,
        quota: [&mut u32; N],
        owner: conn::Id<'d, ID>,
        key: stream::Key,
        error: &crate::conn::Error,
        mode: &mut M,
        report: &mut P,
    ) -> numbers::ErrorCode
    where
        Queue: selected::Placement<'slot, 'd, Source = Target<'d, ID>>,
    {
        let code = error.code();
        respond(mode, identify(owner, key), error, report);
        Self::release(vacant, binding, quota);
        code
    }

    unsafe fn finish<'slot, 'reg, 'row, Flat, Queue, const N: usize, const LIVE: bool>(
        output: Output<'row, 'd, R::Incoming, 9, LIVE, true, false>,
        ready: streams::Writer<
            '_,
            'd,
            crate::ServerRole,
            F,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            event::Retirement,
            NonNull<Encoded>,
        >,
        vacant: selected::Vacant<'slot, 'd, Flat, Target<'d, ID>, Queue>,
        binding: registry::Entry<'reg, R::Task>,
        quota: [&mut u32; N],
        owner: conn::Id<'d, ID>,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        Queue: selected::Placement<'slot, 'd, Source = Target<'d, ID>>,
    {
        let key = output.key();
        let (mut writer, progress) = ready.commit();
        let progress = match progress {
            Ok(progress) => progress.map_break(|_| crate::conn::DataBlock::Egress),
            Err(error) => {
                drop(output);
                let _ = writer.clear();
                let code = Self::reject(vacant, binding, quota, owner, key, &error, mode, report);
                if let Some(retired) = writer.reset::<event::Retirement>(code) {
                    retired.release(mode, owner, cause::Staging::Reset);
                }
                identify(owner, key).retire(mode, life::Outcome::Rejected);
                return ControlTurn::idle();
            }
        };
        Self::release(vacant, binding, quota);
        unsafe {
            head::<_, _, _, _, _, _, Infallible, 9, LIVE, false, true, false>(
                output,
                writer,
                Ok(progress),
                owner,
                ControlFlow::Break(life::Outcome::Completed),
                mode,
                report,
            )
        }
    }

    pub fn scope(&self) -> owner::Scope<Target<'d, ID>> {
        owner::Scope::Exact(owner::Owner::from(self.connection))
    }

    pub fn drive<'brand, 'turn, Flat>(
        &mut self,
        mut tasks: Pin<
            &mut scope::Scope<
                'brand,
                schedule::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
            >,
        >,
        quotas: &mut Flat::Quotas,
        requests: &mut Requests<'d, R, 9>,
        table: &mut registry::Table,
        index: &mut direct::Table<stream::Key, R::Task>,
        limits: &server::Config,
        work: app::Work<'turn, 'd>,
        driver: &mut Local<'d>,
    ) -> (Progress, bool)
    where
        Flat: Queued<'d, ID, R>,
    {
        use result::Selection;

        let mut progress = Progress::default();
        let mut sent = false;
        loop {
            let flow = {
                let mut scope = tasks.as_mut().scope();
                let item = match scope.as_mut().select(self.scope(), work) {
                    Selection::Idle => break,
                    Selection::Yielded => {
                        progress.exhaust();
                        break;
                    }
                    Selection::Ready(item) => item,
                };
                let (selected, context, permit) = item.into_parts(driver);
                let (flow, turn) = Flat::poll(
                    selected, context, permit, quotas, requests, table, index, limits, self,
                    &mut sent,
                );
                requests.requests.account(turn);
                flow
            };
            progress.record();
            if matches!(flow, Flow::Yield) {
                break;
            }
        }
        (progress, sent)
    }

    fn queued_flow(
        queue: Pin<&queue::Owned<'d, Target<'d, ID>>>,
        owner: conn::Id<'d, ID>,
        requeue: bool,
    ) -> Flow {
        if requeue
            || !matches!(
                queue.readiness(owner::Scope::Exact(owner::Owner::from(owner))),
                queue::Wake::Idle,
            )
        {
            Flow::Batch
        } else {
            Flow::Yield
        }
    }

    fn pending<Flat, V: selected::Variant<Flat>>(
        &mut self,
        mut selected: Lease<
            selected::State<'_, 'd, Flat, Target<'d, ID>, Target<'d, ID>, V>,
            lease::Open,
        >,
        requeue: bool,
        index: &direct::Table<stream::Key, R::Task>,
    ) -> (Flow, ControlTurn<crate::conn::DataBlock>) {
        let queue = selected.parts_mut().0.owners();
        let mut entry = if requeue {
            selected.into_parts().0.enqueue()
        } else {
            selected.into_parts().0.idle()
        };
        let target = *entry.target();
        drop(entry);
        if M::ENABLED && index.get(target.stream()).is_some() {
            self.mode.observe(life::Event::TaskPollPending(identify(
                self.connection,
                target.stream(),
            )));
        }
        (
            Self::queued_flow(queue, self.connection, requeue),
            ControlTurn::idle(),
        )
    }

    /// # Safety
    /// The tag names this Incoming's exact fixed output product. A supplied
    /// request vacancy belongs to the same selected task stream.
    pub unsafe fn poll_fixed<
        'plane,
        'call,
        'turn,
        Flat,
        Tag: Copy,
        const ROUTE: usize,
        const N: usize,
    >(
        &mut self,
        mut selected: Lease<
            selected::State<'plane, 'd, Flat, Target<'d, ID>, Target<'d, ID>, Flat::Tag>,
            lease::Open,
        >,
        mut context: Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        quota: [&mut u32; N],
        fixed: Tag,
        sent: &mut bool,
        requests: &mut Requests<'d, R, 9>,
        table: &mut registry::Table,
        index: &mut direct::Table<stream::Key, R::Task>,
        limits: &server::Config,
    ) -> (Flow, ControlTurn<crate::conn::DataBlock>)
    where
        'd: 'call,
        'turn: 'call,
        Flat: task::Place<'d, R, ROUTE, N>,
        Flat::Output: dispatch::Response<'d, 'd, Flat::Route, Infallible, Stream = dispatch::Never>,
    {
        const {
            assert!(N <= 1);
            assert!(
                mem::size_of::<R::Incoming>()
                    >= mem::size_of::<task::Fixed<'d, Tag, Flat::Output>>()
            );
            assert!(
                mem::align_of::<R::Incoming>()
                    >= mem::align_of::<task::Fixed<'d, Tag, Flat::Output>>()
            );
        }
        let (request, output) = {
            let mut value = selected.parts_mut().0.value();
            let request = value.as_ref().get_ref().id;
            // SAFETY: this typed product owns the same pinned Future field.
            let future = unsafe { value.as_mut().map_unchecked_mut(|value| &mut value.future) };
            let (output, _) = unsafe { context::raw::poll(future, context.admitted(permit)) };
            (request, output)
        };
        let requeue = context.take_requeue();
        drop(context);
        let output = match output {
            Poll::Pending => return self.pending(selected, requeue, index),
            Poll::Ready(output) => output,
        };
        let queue = selected.parts_mut().0.owners();
        let stream = selected.parts_mut().0.target().stream();
        let binding = table.entry(index, stream);
        let target = selected.into_parts().0.discard();
        for left in quota {
            *left += 1;
        }
        *sent = true;
        let Some(binding) = binding else {
            drop(output);
            return (
                Self::queued_flow(queue, self.connection, false),
                ControlTurn::idle(),
            );
        };
        binding.discard();

        let call = identify(self.connection, target.stream());
        self.mode.observe(life::Event::TaskPollReady(call));
        let blocked = (self.carrier.queued() >= limits.max_outbound_bytes)
            .then_some(crate::conn::DataBlock::Egress);
        let mut vacant = match {
            let requests: &mut Records<stream::Key, R::Incoming, 9> = &mut requests.requests;
            requests.try_vacant(stream, ())
        } {
            Ok((vacant, ())) => vacant,
            Err(failure) => {
                drop(output);
                requests.retire(
                    self.carrier,
                    self.connection,
                    stream,
                    self.mode,
                    rejected(failure),
                );
                call.retire(self.mode, life::Outcome::Rejected);
                return (Flow::Yield, ControlTurn::idle());
            }
        };
        if blocked.is_none() && self.carrier.streams().headers().is_ready() {
            if let Some(observer) = self.mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::ResponseReady);
            }
            let turn = unsafe {
                Self::complete::<Flat, ROUTE, N, false>(
                    vacant,
                    request,
                    output,
                    self.carrier,
                    self.connection,
                    self.mode,
                    self.report,
                )
            };
            return (Self::queued_flow(queue, self.connection, false), turn);
        }
        let pointer = vacant
            .as_mut_ptr()
            .cast::<task::Fixed<'d, Tag, Flat::Output>>();
        unsafe {
            pointer.as_ptr().write(task::Fixed {
                tag: fixed,
                id: request,
                output,
            })
        };
        let incoming = unsafe { vacant.assume_init() };
        let turn = match blocked {
            Some(blocked) => ControlTurn::from_step(DataTurn::Blocked(blocked), WorkClass::Control),
            None => ControlTurn::blocked(crate::conn::DataBlock::Egress),
        }
        .apply(incoming);
        if let Some(observer) = self.mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        (Self::queued_flow(queue, self.connection, false), turn)
    }

    /// # Safety
    /// NativeTag names the original Incoming control variant for this route.
    pub unsafe fn poll_stream<
        'plane,
        'call,
        'turn,
        Flat,
        HeadCase: Copy,
        NativeTag: Copy,
        const ROUTE: usize,
        const N: usize,
    >(
        &mut self,
        mut selected: Lease<
            selected::State<'plane, 'd, Flat, Target<'d, ID>, Target<'d, ID>, Flat::Tag>,
            lease::Open,
        >,
        mut context: Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        head_tag: HeadCase,
        task_tag: NativeTag,
        quota: [&mut u32; N],
        sent: &mut bool,
        requests: &mut Requests<'d, R, 9>,
        table: &mut registry::Table,
        index: &mut direct::Table<stream::Key, R::Task>,
        limits: &server::Config,
    ) -> (Flow, ControlTurn<crate::conn::DataBlock>)
    where
        'd: 'call,
        'turn: 'call,
        Flat: task::Place<'d, R, ROUTE, N>,
        Flat::Terminal: Terminal<'d, ID, R, Flat, ROUTE, N>,
        HeadCase: selected::Variant<Flat, Value = task::Head<'d, HeadCase, Flat::Output>>,
    {
        const {
            assert!(N <= 1);
        }
        let (request, output) = {
            let mut value = selected.parts_mut().0.value();
            let request = value.as_ref().get_ref().id;
            // SAFETY: this typed product owns the same pinned Future field.
            let future = unsafe { value.as_mut().map_unchecked_mut(|value| &mut value.future) };
            let (output, _) = unsafe { context::raw::poll(future, context.admitted(permit)) };
            (request, output)
        };
        let output = match output {
            Poll::Pending => {
                let requeue = context.take_requeue();
                drop(context);
                return self.pending(selected, requeue, index);
            }
            Poll::Ready(output) => output,
        };
        let queue = selected.parts_mut().0.owners();
        let stream = selected.parts_mut().0.target().stream();
        // SAFETY: The final vacancy retains the pinned storage while Future ends before Context.
        let task_row = unsafe { selected.into_parts().0.clear() };
        let _ = context.take_requeue();
        drop(context);
        *sent = true;
        let Some(binding) = table.entry(index, stream) else {
            drop(
                task_row
                    .write::<HeadCase>(task::Head {
                        tag: head_tag,
                        completed: output,
                        id: request,
                    })
                    .idle(),
            );
            return (
                Self::queued_flow(queue, self.connection, false),
                ControlTurn::idle(),
            );
        };
        let blocked = (self.carrier.queued() >= limits.max_outbound_bytes
            || !self.carrier.streams().headers().is_ready())
        .then_some(crate::conn::DataBlock::Egress);
        let mut vacant = match {
            let requests: &mut Records<stream::Key, R::Incoming, 9> = &mut requests.requests;
            requests.try_vacant(stream, ())
        } {
            Ok((vacant, ())) => vacant,
            Err(failure) => {
                requests.retire(
                    self.carrier,
                    self.connection,
                    stream,
                    self.mode,
                    rejected(failure),
                );
                binding.discard();
                let _ = task_row
                    .write::<HeadCase>(task::Head {
                        tag: head_tag,
                        completed: output,
                        id: request,
                    })
                    .idle()
                    .discard();
                for left in quota {
                    *left += 1;
                }
                let call = identify(self.connection, stream);
                self.mode.observe(life::Event::TaskCancelled(call));
                call.retire(self.mode, life::Outcome::Rejected);
                return (Flow::Yield, ControlTurn::idle());
            }
        };
        if blocked.is_none() {
            let call = identify(self.connection, stream);
            self.mode.observe(life::Event::TaskPollReady(call));
            if let Some(observer) = self.mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::ResponseReady);
            }
            // SAFETY: Head and registry loan belong to this same completed task and output row.
            let turn = unsafe {
                <Flat::Terminal as Terminal<'d, ID, R, Flat, ROUTE, N>>::complete(
                    self, task_row, request, output, binding, vacant, quota,
                )
            };
            return (Self::queued_flow(queue, self.connection, false), turn);
        }
        let current = task_row.write::<HeadCase>(task::Head {
            tag: head_tag,
            completed: output,
            id: request,
        });
        let mut entry = current.idle();
        unsafe {
            vacant
                .as_mut_ptr()
                .as_ptr()
                .cast::<NativeTag>()
                .write(task_tag);
        }
        let incoming = unsafe { vacant.assume_init() };
        let turn = ControlTurn::from_step(
            blocked.map_or(DataTurn::Progress(WorkClass::Control), DataTurn::Blocked),
            WorkClass::Control,
        )
        .apply(incoming);
        entry.target().reported();
        let call = identify(self.connection, stream);
        self.mode.observe(life::Event::TaskPollReady(call));
        if let Some(observer) = self.mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        drop(binding);
        drop(entry);
        (Self::queued_flow(queue, self.connection, false), turn)
    }

    pub fn poll_head<'call, 'turn, Flat>(
        &mut self,
        selected: Lease<selected::State<'_, 'd, Flat, Target<'d, ID>, Target<'d, ID>>, lease::Open>,
        mut context: Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        index: &direct::Table<stream::Key, R::Task>,
    ) -> (Flow, ControlTurn<crate::conn::DataBlock>)
    where
        'd: 'call,
        'turn: 'call,
    {
        let admitted = context.admitted(permit);
        drop(admitted);
        let requeue = context.take_requeue();
        drop(context);
        self.pending(selected, requeue, index)
    }

    /// # Safety
    /// The tags select this route's native Body and End publication variants.
    pub unsafe fn poll_body<'plane, 'call, 'turn, Flat, S, Case: Copy, Tag: Copy, const N: usize>(
        &mut self,
        mut selected: Lease<
            selected::State<'plane, 'd, Flat, Target<'d, ID>, Target<'d, ID>, Case>,
            lease::Open,
        >,
        mut context: Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        quota: [&mut u32; N],
        body_tag: Tag,
        end_tag: Tag,
        sent: &mut bool,
        requests: &mut Requests<'d, R, 9>,
        table: &mut registry::Table,
        index: &mut direct::Table<stream::Key, R::Task>,
        limits: &server::Config,
    ) -> (Flow, ControlTurn<crate::conn::DataBlock>)
    where
        'd: 'call,
        'turn: 'call,
        S: Stream<'d>,
        Case: selected::Variant<Flat, Value = task::Body<Case, S>>,
        S::Item: TryInto<Chunk<'d>>,
        <S::Item as TryInto<Chunk<'d>>>::Error: Debug,
    {
        use context::raw;
        use sark_http::owner;

        const {
            assert!(N <= 1);
        }
        let output = {
            let mut value = selected.parts_mut().0.value();
            // SAFETY: these are disjoint fields of the retained initialized Body.
            // Only stream is pinned; it stays at its original address until Drop.
            let value = unsafe { value.as_mut().get_unchecked_mut() };
            let admitted = context.admitted(permit);
            if value.held {
                drop(admitted);
                Poll::Pending
            } else {
                match unsafe { raw::poll_next(Pin::new_unchecked(&mut value.stream), admitted) } {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(Some(item)) => {
                        value.held = true;
                        Poll::Ready(Some(item.try_into()))
                    }
                    Poll::Ready(None) => Poll::Ready(None),
                }
            }
        };
        let requeue = context.take_requeue();
        drop(context);
        let item = match output {
            Poll::Pending => return self.pending(selected, requeue, index),
            Poll::Ready(item) => item,
        };
        let queue = selected.parts_mut().0.owners();
        *sent = true;
        let turn = if let Some(item) = item {
            let mut entry = selected.into_parts().0.idle();
            let target = *entry.target();
            let stream = target.stream();
            let Some(binding) = table.entry(index, stream) else {
                drop(item);
                drop(entry);
                return (
                    Self::queued_flow(queue, self.connection, false),
                    ControlTurn::idle(),
                );
            };
            let chunk = match item {
                Ok(chunk) => chunk,
                Err(error) => {
                    let call = identify(self.connection, stream);
                    respond(self.mode, call, &error, self.report);
                    drop(error);
                    // SAFETY: The resumed Source returned its preceding output row before retirement.
                    response::raw::retire::<_, _, _, _, true, false>(
                        self.carrier,
                        self.connection,
                        stream,
                        self.mode,
                        numbers::ErrorCode::InternalError,
                    );
                    binding.discard();
                    let _ = entry.discard();
                    for left in quota {
                        *left += 1;
                    }
                    call.retire(self.mode, life::Outcome::Rejected);
                    return (Flow::Yield, ControlTurn::idle());
                }
            };
            let blocked = (self.carrier.queued() >= limits.max_outbound_bytes)
                .then_some(crate::conn::DataBlock::Egress);
            let mut vacant = match {
                let requests: &mut Records<stream::Key, R::Incoming, 9> = &mut requests.requests;
                requests.try_vacant(stream, ())
            } {
                Ok((vacant, ())) => vacant,
                Err(failure) => {
                    drop(chunk);
                    requests.retire(
                        self.carrier,
                        self.connection,
                        stream,
                        self.mode,
                        rejected(failure),
                    );
                    binding.discard();
                    let _ = entry.discard();
                    for left in quota {
                        *left += 1;
                    }
                    identify(self.connection, stream).retire(self.mode, life::Outcome::Rejected);
                    return (Flow::Yield, ControlTurn::idle());
                }
            };
            let target = vacant.as_mut_ptr();
            let acquired = unsafe {
                response::raw::BodyLayout::<Tag>::chunk::<_, conn::Id<'d, ID>, M>(
                    target, body_tag, chunk,
                )
            };
            let incoming = unsafe { vacant.assume_init() };
            let turn = ControlTurn::from_step(
                blocked.map_or(DataTurn::Progress(WorkClass::Data), DataTurn::Blocked),
                WorkClass::Data,
            )
            .apply(incoming);
            if !acquired.is_empty() {
                owners::Projection::new(self.mode).apply(owner::Effect::new(
                    identify(self.connection, stream),
                    acquired,
                    owner::Change::StagingAcquired(cause::Acquire::StreamChunk),
                ));
            }
            drop(binding);
            drop(entry);
            turn
        } else {
            let stream = selected.parts_mut().0.target().stream();
            let binding = table.entry(index, stream);
            let target = selected.into_parts().0.discard();
            for left in quota {
                *left += 1;
            }
            if let Some(binding) = binding {
                binding.discard();
                let blocked = (self.carrier.queued() >= limits.max_outbound_bytes)
                    .then_some(crate::conn::DataBlock::Egress);
                let mut vacant = match {
                    let requests: &mut Records<stream::Key, R::Incoming, 9> =
                        &mut requests.requests;
                    requests.try_vacant(target.stream(), ())
                } {
                    Ok((vacant, ())) => vacant,
                    Err(failure) => {
                        requests.retire(
                            self.carrier,
                            self.connection,
                            stream,
                            self.mode,
                            rejected(failure),
                        );
                        identify(self.connection, stream)
                            .retire(self.mode, life::Outcome::Rejected);
                        return (Flow::Yield, ControlTurn::idle());
                    }
                };
                // SAFETY: End is payload-free; the Source and registry have already retired.
                unsafe { vacant.as_mut_ptr().as_ptr().cast::<Tag>().write(end_tag) };
                let incoming = unsafe { vacant.assume_init() };
                ControlTurn::from_step(
                    blocked.map_or(DataTurn::Progress(WorkClass::Control), DataTurn::Blocked),
                    WorkClass::Control,
                )
                .apply(incoming)
            } else {
                ControlTurn::idle()
            }
        };
        (Self::queued_flow(queue, self.connection, false), turn)
    }

    fn release<'slot, 'reg, Flat, Queue, const N: usize>(
        vacant: selected::Vacant<'slot, 'd, Flat, Target<'d, ID>, Queue>,
        task: registry::Entry<'reg, R::Task>,
        quota: [&mut u32; N],
    ) where
        Queue: selected::Placement<'slot, 'd, Source = Target<'d, ID>>,
    {
        task.discard();
        drop(vacant);
        for left in quota {
            *left += 1;
        }
    }

    /// # Safety
    /// The original row names the completed Head in this same registered task scope.
    pub unsafe fn write<'brand, 'row, Flat>(
        row: entry::raw::Slot<'row, stream::Key, R::Incoming, 9, true>,
        carrier: &mut Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        tasks: &mut registry::Table,
        index: &mut direct::Table<stream::Key, schedule::Id<'brand, 'd, ID>>,
        mut scope: Pin<
            &mut scope::Scope<
                'brand,
                schedule::Storage<'d, Flat, ID, Target<'d, ID>, Target<'d, ID>>,
            >,
        >,
        quotas: &mut Flat::Quotas,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        R: Worker<'d, ID, Task = schedule::Id<'brand, 'd, ID>>,
        'd: 'row,
        Flat: task::Storage<'d> + Queued<'d, ID, R>,
    {
        if !carrier.streams().headers().is_ready() {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        }
        let key = row.key();
        let Some(binding) = tasks.entry(index, key) else {
            drop(row.into_uninit());
            reject::<_, _, _, _, true>(
                carrier,
                identify(owner, key),
                numbers::ErrorCode::InternalError,
                mode,
            );
            return ControlTurn::idle();
        };
        let mut entries = scope.as_mut().scope();
        let entry: schedule::Entry<'_, 'd, Flat, Target<'d, ID>, Target<'d, ID>> = unsafe {
            depot::raw::Proof::<_, Initialized<()>>::new((
                entries.as_mut(),
                binding.task().position(),
            ))
        }
        .into();
        let mut native = Completion {
            carrier,
            connection: owner,
            mode,
            report,
            application: PhantomData::<*const R>,
        };
        unsafe { Flat::consume_head(entry, binding, row, quotas, &mut native) }
    }
}
