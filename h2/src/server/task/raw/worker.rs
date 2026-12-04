use crate::{
    conn::event,
    frame::numbers,
    server::{
        self, ParsedHead,
        app::Response,
        payload, response,
        task::{
            self, Connection, Product, identify, input::seed,
            timers::Transitions,
            works,
        },
    },
    stream,
};
use dope::{
    core::{
        BranchError,
        driver::{
            Local,
            route::Identity,
            schedule::{clock::timer::Timer, ready::task::owner},
        },
        executor::task::{
            Fiber,
            storage::fixed::schedule::{self, queue},
        },
    },
    manifold::network::listener::conn,
};
use o3::{
    buffer::resident::bound,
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
        server::drain::Progress,
        stream::Boundary,
        task::{Storage,response::State},
    },
    request,
    route::{self, guard},
};
use sark_http::{
    field::metadata::section::{self, rules, state},
    method::Method,
    request::{Id, Seq},
};
use std::{convert::Infallible, fmt::Debug, mem, num::NonZero, ops::ControlFlow, pin::Pin, ptr};

pub trait Worker<'d, ID: Identity + 'd>:
    task::raw::Select<'d, ID, 9, Evidence = event::Retirement> + Sized
{
    type Plan: rules::Policy;
    type Egress: bound::Bound + 'd;
    type OwnerCause: Debug;
    type RetireCause: Debug;
    type Task;
    type Work: works::raw::Schedule<'d, ID, Self>;

    fn task_count(index: &Self::Index) -> usize;

    fn take_task<'a>(
        registry: &'a mut Self::Registry,
        index: &mut Self::Index,
        key: stream::Key,
    ) -> Option<task::raw::Removed<'a, Self::Task>>;

    fn close_tasks<M: life::Mode<conn::Id<'d, ID>, stream::Key>>(
        self: Pin<&mut Self>,
        registry: &mut Self::Registry,
        index: &mut Self::Index,
        requests: &mut task::raw::Requests<Self::Incoming, 9>,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
    );

    fn register(
        self: Pin<&Self>,
        owner: owner::Owner<server::Target<'d, ID>>,
    ) -> Result<(), Self::OwnerCause>;

    fn try_retire(
        self: Pin<&Self>,
        owner: owner::Owner<server::Target<'d, ID>>,
    ) -> Result<(), Self::RetireCause>;

    fn has_work(self: Pin<&Self>, scope: owner::Scope<server::Target<'d, ID>>) -> bool;

    fn wake(self: Pin<&mut Self>, scope: owner::Scope<server::Target<'d, ID>>) -> queue::Wake;

    fn cancel<M: life::Mode<conn::Id<'d, ID>, stream::Key>>(
        self: Pin<&mut Self>,
        task: task::raw::Removed<'_, Self::Task>,
        call: exchange::Id<conn::Id<'d, ID>, stream::Key>,
        mode: &mut M,
    );

    fn released<F, M>(
        mut self: Pin<&mut Self>,
        conn: &mut Connection<'d, F>,
        tasks: &mut Self::Registry,
        index: &mut Self::Index,
        owner: conn::Id<'d, ID>,
        key: stream::Key,
        code: numbers::ErrorCode,
        mode: &mut M,
    ) where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        response::raw::retire::<_, _, _, _, true, false>(conn, owner, key, mode, code);
        let call = exchange::Id::new(owner, key);
        if let Some(task) = Self::take_task(tasks, index, key) {
            Self::cancel(self.as_mut(), task, call, mode);
        }
        call.retire(mode, life::Outcome::Rejected);
    }

    fn drive_tasks<'work, M, P, F>(
        self: Pin<&mut Self>,
        turn: &mut task::raw::Turn<'_, 'work, 'd, conn::Id<'d, ID>, M, P>,
        carrier: &mut Connection<'d, F>,
        requests: &mut task::raw::Requests<Self::Incoming, 9>,
        table: &mut Self::Registry,
        index: &mut Self::Index,
        limits: &server::Config,
        driver: &mut Local<'d>,
    ) -> (Progress, bool)
    where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy;

    fn begin<M, P>(
        self: Pin<&mut Self>,
        head: state::RetainedHead<
            <Self::Plan as section::Policy>::Block,
            state::Selected<Self::Plan>,
        >,
        requests: &mut task::raw::Requests<Self::Incoming, 9>,
        carrier: &mut Connection<'d, Self::Plan>,
        key: stream::Key,
        boundary: Boundary,
        tasks: &mut Self::Registry,
        index: &mut Self::Index,
        limits: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>;

    fn begin_prefix<M, P, const PREFIX: usize, S: rules::RawSelection>(
        self: Pin<&mut Self>,
        head: state::RetainedHead<
            <rules::RetainRaw<PREFIX, S> as section::Policy>::Block,
            state::Selected<rules::RetainRaw<PREFIX, S>>,
        >,
        requests: &mut task::raw::Requests<Self::Incoming, 9>,
        carrier: &mut Connection<'d, rules::RetainRaw<PREFIX, S>>,
        key: stream::Key,
        boundary: Boundary,
        tasks: &mut Self::Registry,
        index: &mut Self::Index,
        limits: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>;
    unsafe fn open<
        'row,
        'value,
        'slot,
        'brand,
        Flat,
        Q,
        C,
        Tag: Copy,
        O,
        F,
        M,
        Case: Copy,
        const LIVE: bool,
    >(
        row: entry::raw::Slot<'row, stream::Key, Self::Incoming, 9, LIVE>,
        mut value: credit::raw::Loan<slot::Occupied<'value, Product<'d, Tag, Q, admit::Open>>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        budget: NonZero<usize>,
        carrier: &mut Connection<'d, F>,
        storage: task::raw::Streams<'slot, 'brand, 'd, Flat, ID, Case, &'slot mut Flat::Quotas>,
        mode: &mut M,
    ) where
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        F: rules::Policy,
        Flat: Storage<'d>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        let call = identify(storage.connection, row.key());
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
            use crate::server::task::input::admit::raw::opened;
            opened::<ID, Self::Incoming, Flat, Case, C, _, _, _, _, LIVE>(
                row, value, progress, ledger, carrier, storage, mode,
            )
        };
    }

    unsafe fn closed<
        'row,
        'value,
        'slot,
        'brand,
        Flat,
        Q,
        C,
        Tag: Copy,
        O,
        F,
        M,
        Case: Copy,
        const LIVE: bool,
        const DATA: usize,
    >(
        row: entry::raw::Slot<'row, stream::Key, Self::Incoming, 9, LIVE>,
        value: credit::raw::Loan<slot::Occupied<'value, Product<'d, Tag, Q, admit::Finished>>, O>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        storage: task::raw::Streams<'slot, 'brand, 'd, Flat, ID, Case, &'slot mut Flat::Quotas>,
        mode: &mut M,
    ) where
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        F: rules::Policy,
        Flat: Storage<'d>,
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
        let call = identify(storage.connection, key);
        if let Some(observer) = mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::BodyProgress);
        }
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(call));
        }
        for data in data {
            data.discard();
        }
        let code = match unsafe {
            task::raw::release_request(row, value, ledger, storage.connection, mode)
        } {
            Ok(()) => numbers::ErrorCode::ProtocolError,
            Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
        };
        storage.reset(carrier, key, code, mode);
    }

    unsafe fn guard_open<'row, 'value, Q, C, G, S, Tag: Copy, O, F, M, P>(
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
        limits: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> ControlFlow<numbers::ErrorCode>
    where
        Self::Incoming: task::raw::Incoming<'d, HeadTag = Tag, BodyTag = Tag, BodyState = State>,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        Q::Head: request::Read<Q>,
        C: flow::raw::Codec<'d>,
        C::SeedError: Into<BranchError<C::InitError, C::JoinError>>,
        G: guard::Guard<S>,
        O: credit::Origin,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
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
            seed::raw::request::<
                Self::Incoming,
                Q,
                C,
                G,
                S,
                Tag,
                O,
                F,
                conn::Id<'d, ID>,
                M,
                P,
                false,
            >(
                input,
                method,
                app,
                ids,
                recv,
                status,
                ledger,
                carrier,
                turn.owner,
                limits,
                turn.mode,
                turn.report,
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
        storage: task::raw::Streams<'task, 'brand, 'd, Flat, ID, Case, &'task mut [u32; TOTAL]>,
        maker: &K,
        app: &&'env S,
        timer: &Timer<'d>,
        limits: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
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
        Self::Incoming: task::raw::Incoming<'d, HeadTag = Tag, BodyTag = Tag, BodyState = State>,
        Flat: Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy
            + schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        let mut input = match unsafe {
            seed::raw::request::<
                Self::Incoming,
                Q,
                C,
                G,
                S,
                Tag,
                O,
                F,
                conn::Id<'d, ID>,
                M,
                P,
                true,
            >(
                input,
                method,
                *app,
                ids,
                recv,
                status,
                ledger,
                carrier,
                turn.owner,
                limits,
                turn.mode,
                turn.report,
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
            storage
                .finished::<Self::Incoming, Q, C, Tag, O, Future, S, K, F, M, INDEX, QUOTA, true>(
                    row, value, ledger, budget, carrier, maker, app, timer, turn.mode,
                )
        };
        (ControlFlow::Continue(()), turn)
    }
}
