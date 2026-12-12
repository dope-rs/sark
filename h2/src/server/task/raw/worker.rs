use crate::server::SelectedInput;
use crate::{
    conn::event,
    frame::numbers,
    server::{
        self, ParsedHead, lane, response,
        task::{
            self, Connection, Product, identify,
            input::{guard, seed},
            registry,
            works::{self, BUILD_LANE},
        },
    },
    stream,
};
use dope::{
    core::{
        driver::{
            Local,
            route::Identity,
            schedule::{app::Permit, clock::timer::Timer, ready::task::owner},
        },
        executor::task::{
            Fiber,
            storage::fixed::schedule::{self, queue},
        },
    },
    manifold::network::listener::conn,
};
use o3::depot::array::Index;
use o3::{
    buffer::resident::bound,
    depot::{map::keyed::exact::phase, queue::indexed::lanes::entry},
    mem::slot,
};
use sark_core::{
    deadline::control::Transitions,
    body::{self, admit, credit, flow},
    decode,
    life::{self, exchange},
    manifold::{
        schedule::ControlTurn,
        server::drain::Progress,
        task::{Charge, Handler, Storage, response::State},
    },
    request,
    route::{self, guard::Guard},
};
use sark_http::{
    field::metadata::section::{rules, state::decode::Head},
    method::Method,
    request::{Id, Seq},
};
use std::{convert::Infallible, fmt::Debug, mem, ops::ControlFlow, pin::Pin, ptr};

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
    ) -> Option<registry::raw::Removed<'a, Self::Task>>;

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
        task: registry::raw::Removed<'_, Self::Task>,
        call: exchange::Id<conn::Id<'d, ID>, stream::Key>,
        mode: &mut M,
    );

    fn released<F, M>(
        router: &mut works::Router<'_, Self, Self::Registry, Self::Index>,
        conn: &mut Connection<'d, F>,
        call: exchange::Id<conn::Id<'d, ID>, stream::Key>,
        code: numbers::ErrorCode,
        mode: &mut M,
    ) where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions<stream::Key>>,
    {
        response::raw::retire::<_, _, true, false>(
            conn.egress(),
            call.connection(),
            call.stream(),
            mode,
            code,
        );
        Self::reject(router, call, mode);
    }

    fn reject<M: life::Mode<conn::Id<'d, ID>, stream::Key>>(
        router: &mut works::Router<'_, Self, Self::Registry, Self::Index>,
        call: exchange::Id<conn::Id<'d, ID>, stream::Key>,
        mode: &mut M,
    ) {
        if let Some(task) = Self::take_task(router.registry, router.index, call.stream()) {
            router.core.as_mut().cancel(task, call, mode);
        }
        call.retire(mode, life::Outcome::Rejected);
    }

    fn drive_tasks<'work, X>(
        self: Pin<&mut Self>,
        turn: &mut task::raw::Turn<'_, 'work, 'd, X>,
        carrier: &mut Connection<'d, X::Fields>,
        requests: &mut task::raw::Requests<Self::Incoming, 9>,
        table: &mut Self::Registry,
        index: &mut Self::Index,
        driver: &mut Local<'d>,
    ) -> (Progress, bool)
    where
        X: lane::Plan<'d, Conn = conn::Id<'d, ID>>;

    fn begin<X>(
        router: &mut works::Router<'_, Self, Self::Registry, Self::Index>,
        head: Head<Self::Plan>,
        opening: &mut super::Opening<'_, '_, '_, 'd, Self::Incoming, X>,
        permit: Permit<'_, 'd>,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        X: lane::Plan<
                'd,
                Conn = conn::Id<'d, ID>,
                Fields = Self::Plan,
                Evidence = event::Retirement,
            >;

    fn begin_prefix<X, const PREFIX: usize, S: rules::RawSelection>(
        router: &mut works::Router<'_, Self, Self::Registry, Self::Index>,
        head: Head<rules::RetainRaw<PREFIX, S>>,
        opening: &mut super::Opening<'_, '_, '_, 'd, Self::Incoming, X>,
        permit: Permit<'_, 'd>,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        X: lane::Plan<
                'd,
                Conn = conn::Id<'d, ID>,
                Fields = rules::RetainRaw<PREFIX, S>,
                Evidence = event::Retirement,
            >;
    /// # Safety
    /// The selected row and product must share the original open input and credit account.
    unsafe fn open<'row, 'value, 'slot, 'brand, Flat, Q, O, F, M, Case: Copy, Stage: entry::raw::Phase>(
        row: entry::raw::Slot<'row, stream::Key, Self::Incoming, 9, Stage>,
        mut value: credit::raw::Loan<
            slot::Occupied<'value, Product<'d, Self::Incoming, Q, admit::Open>>,
            O,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        storage: task::raw::Streams<'slot, 'brand, 'd, Flat, ID, Case, &'slot mut Flat::Quotas>,
        mode: &mut M,
    ) where
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible>,
        F: rules::Policy,
        Flat: Storage<'d>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions<stream::Key>>,
    {
        let call = identify(storage.connection, row.key());
        let progress = {
            let mut evidence = mode.body(call);
            flow::raw::Codec::poll_open(
                decode::raw::Buffered::body(value.reborrow()),
                ledger,
                &mut evidence,
                body::DEFAULT_BUILD_STEP_BUDGET,
            )
        };
        unsafe {
            use crate::server::task::input::admit::raw::opened;
            opened::<ID, Self::Incoming, Flat, Case, Q::Codec, _, _, _, _, Stage>(
                row, value, progress, ledger, carrier, storage, mode,
            )
        };
    }

    /// # Safety
    /// The selected open row must contain this generated guard, head and receiver layout.
    unsafe fn guard_open<'row, 'value, Q, G, S, O, X>(
        current: SelectedInput<'_, '_, 'row, 'value, '_, '_, 'd, Self::Incoming, O, X, 9>,
        method: &Method,
        app: &S,
        ids: &Seq<'d>,
        recv: <Self::Incoming as super::Incoming<'d>>::Tag,
    ) -> ControlFlow<numbers::ErrorCode>
    where
        Self::Incoming: task::raw::Incoming<'d, BodyState = State>,
        Q: route::Own<'d, Infallible, Infallible>,
        Q::Head: request::Read<Q>,
        G: Guard<S>,
        O: credit::Origin,
        X: lane::Plan<'d, Conn = conn::Id<'d, ID>, Evidence = event::Retirement>,
    {
        let super::Input {
            row: mut input,
            ledger,
            native: carrier,
            turn,
        } = current;
        let metadata = input.as_mut_ptr();
        let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() }.cast::<task::Buffered<
            'd,
            Self::Incoming,
            ParsedHead<Q>,
            task::Buffer<'d, Q>,
        >>();
        let len = unsafe { &*ptr::addr_of!((*pointer.as_ptr()).body) }.len();
        let input = match unsafe {
            guard::raw::check::<
                Self::Incoming,
                Q,
                flow::raw::Receiver<'d, task::Buffer<'d, Q>, Infallible, Infallible>,
                G,
                S,
                O,
                X,
                false,
            >(input, method, app, ledger, carrier, turn)
        } {
            Ok(input) => input,
            Err(control) => return control,
        };
        match unsafe {
            seed::raw::request::<Self::Incoming, Q, O, X, false>(
                input, ids, recv, ledger, carrier, turn,
            )
        } {
            Ok(Some(input)) => {
                let mut metadata = mem::ManuallyDrop::new(input.into_uninit());
                let mut row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
                if len != 0 {
                    row.move_to_back(Index::at::<BUILD_LANE>());
                }
                ControlFlow::Continue(())
            }
            Ok(None) => ControlFlow::Continue(()),
            Err(code) => ControlFlow::Break(code),
        }
    }

    /// # Safety
    /// The selected finished row and task destination must match this guarded route.
    unsafe fn guard_end<
        'row,
        'value,
        'task,
        'brand,
        'env,
        Q,
        G,
        O,
        Flat,
        Case,
        Future,
        S,
        K,
        X,
        const TOTAL: usize,
        const QUOTA: usize,
    >(
        current: SelectedInput<'_, '_, 'row, 'value, '_, '_, 'd, Self::Incoming, O, X, 9>,
        method: &Method,
        ids: &Seq<'d>,
        recv: <Self::Incoming as super::Incoming<'d>>::Tag,
        storage: task::raw::Streams<'task, 'brand, 'd, Flat, ID, Case, &'task mut [u32; TOTAL]>,
        handler: Handler<'_, 'env, 'd, K, S>,
    ) -> (
        ControlFlow<numbers::ErrorCode>,
        ControlTurn<crate::conn::DataBlock>,
    )
    where
        'd: 'env,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible>,
        Q::Head: request::Read<Q>,
        G: Guard<S>,
        Self::Incoming: task::raw::Incoming<'d, BodyState = State>,
        Flat: Storage<'d, Quotas = [u32; TOTAL]>,
        Case: Copy
            + schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>
            + Charge<[u32; TOTAL], QUOTA>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        X: lane::Plan<'d, Conn = conn::Id<'d, ID>, Evidence = event::Retirement>,
    {
        let super::Input {
            row: input,
            ledger,
            native: carrier,
            turn,
        } = current;
        let input = match unsafe {
            guard::raw::check::<
                Self::Incoming,
                Q,
                flow::raw::Receiver<
                    'd,
                    task::Buffer<'d, Q>,
                    Infallible,
                    Infallible,
                    admit::Buffered,
                >,
                G,
                S,
                O,
                X,
                false,
            >(input, method, *handler.state, ledger, carrier, turn)
        } {
            Ok(input) => input,
            Err(control) => return (control, ControlTurn::idle()),
        };
        let mut input = match unsafe {
            seed::raw::request::<Self::Incoming, Q, O, X, true>(
                input, ids, recv, ledger, carrier, turn,
            )
        } {
            Ok(Some(input)) => input,
            Ok(None) => return (ControlFlow::Continue(()), ControlTurn::idle()),
            Err(code) => return (ControlFlow::Break(code), ControlTurn::idle()),
        };
        let metadata = input.as_mut_ptr();
        let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() }.cast::<Product<
            'd,
            Self::Incoming,
            Q,
            admit::Finished,
        >>();
        let value = unsafe { input.project(pointer) };
        let row = unsafe { metadata.as_ptr().read() };
        let turn = unsafe {
            storage.finished::<Self::Incoming, Q, O, Future, S, K, X::Fields, X::Mode, QUOTA, phase::Occupied>(
                row, value, ledger, carrier, handler, turn.mode,
            )
        };
        (ControlFlow::Continue(()), turn)
    }
}
