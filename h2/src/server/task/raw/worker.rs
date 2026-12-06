use crate::server::SelectedInput;
use crate::{
    conn::event,
    frame::numbers,
    server::{
        self, ParsedHead,
        app::Response,
        response,
        task::{
            self, Connection, Product, identify,
            input::{guard, seed},
            registry,
            timers::Transitions,
            works,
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
use o3::{
    buffer::resident::bound,
    depot::{array::Index, queue::indexed::lanes::entry},
    mem::slot,
};
use sark_core::{
    body::{self, admit, credit, flow},
    decode,
    life::{self, exchange},
    manifold::{
        schedule::ControlTurn,
        server::drain::Progress,
        task::{Handler, Storage, response::State},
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
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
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

    fn drive_tasks<'work, M, P, F>(
        self: Pin<&mut Self>,
        turn: &mut task::raw::Turn<'_, 'work, 'd, conn::Id<'d, ID>, M, P>,
        carrier: &mut Connection<'d, F>,
        requests: &mut task::raw::Requests<Self::Incoming, 9>,
        table: &mut Self::Registry,
        index: &mut Self::Index,
        driver: &mut Local<'d>,
    ) -> (Progress, bool)
    where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
        F: rules::Policy;

    fn begin<M, P>(
        router: &mut works::Router<'_, Self, Self::Registry, Self::Index>,
        head: Head<Self::Plan>,
        opening: &mut super::Opening<
            '_,
            '_,
            '_,
            'd,
            Self::Incoming,
            Self::Plan,
            event::Retirement,
            conn::Id<'d, ID>,
            M,
            P,
        >,
        permit: Permit<'_, 'd>,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>;

    fn begin_prefix<M, P, const PREFIX: usize, S: rules::RawSelection>(
        router: &mut works::Router<'_, Self, Self::Registry, Self::Index>,
        head: Head<rules::RetainRaw<PREFIX, S>>,
        opening: &mut super::Opening<
            '_,
            '_,
            '_,
            'd,
            Self::Incoming,
            rules::RetainRaw<PREFIX, S>,
            event::Retirement,
            conn::Id<'d, ID>,
            M,
            P,
        >,
        permit: Permit<'_, 'd>,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>;
    /// # Safety
    /// The selected row and product must share the original open input and credit account.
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
                decode::raw::Buffered::body(value.reborrow()),
                ledger,
                &mut evidence,
                body::DEFAULT_BUILD_STEP_BUDGET,
            )
        };
        unsafe {
            use crate::server::task::input::admit::raw::opened;
            opened::<ID, Self::Incoming, Flat, Case, C, _, _, _, _, LIVE>(
                row, value, progress, ledger, carrier, storage, mode,
            )
        };
    }

    /// # Safety
    /// The selected open row must contain this generated guard, head and receiver layout.
    unsafe fn guard_open<'row, 'value, Q, C, G, S, Tag: Copy, O, F, M, P>(
        current: SelectedInput<
            '_,
            '_,
            'row,
            'value,
            '_,
            '_,
            'd,
            Self::Incoming,
            O,
            F,
            event::Retirement,
            conn::Id<'d, ID>,
            M,
            P,
            9,
        >,
        method: &Method,
        app: &S,
        ids: &Seq<'d>,
        recv: Tag,
    ) -> ControlFlow<numbers::ErrorCode>
    where
        Self::Incoming: task::raw::Incoming<'d, HeadTag = Tag, BodyTag = Tag, BodyState = State>,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        Q::Head: request::Read<Q>,
        C: flow::raw::Codec<'d>,
        G: Guard<S>,
        O: credit::Origin,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        let super::Input {
            row: mut input,
            ledger,
            native: carrier,
            turn,
        } = current;
        let metadata = input.as_mut_ptr();
        let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() }.cast::<decode::raw::Buffered<
            Tag,
            ParsedHead<Q>,
            flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible>,
            mem::MaybeUninit<response::Head<'d>>,
        >>();
        let len = unsafe { &*ptr::addr_of!((*pointer.as_ptr()).body) }.len();
        let input = match unsafe {
            guard::raw::check::<
                Self::Incoming,
                Q,
                flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible>,
                mem::MaybeUninit<response::Head<'d>>,
                Tag,
                G,
                S,
                O,
                F,
                event::Retirement,
                conn::Id<'d, ID>,
                M,
                P,
                false,
            >(input, method, app, ledger, carrier, turn)
        } {
            Ok(input) => input,
            Err(control) => return control,
        };
        match unsafe {
            seed::raw::request::<Self::Incoming, Q, C, Tag, O, F, conn::Id<'d, ID>, M, P, false>(
                input, ids, recv, ledger, carrier, turn,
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

    /// # Safety
    /// The selected finished row and task destination must match this guarded route.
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
        current: SelectedInput<
            '_,
            '_,
            'row,
            'value,
            '_,
            '_,
            'd,
            Self::Incoming,
            O,
            F,
            event::Retirement,
            conn::Id<'d, ID>,
            M,
            P,
            9,
        >,
        method: &Method,
        ids: &Seq<'d>,
        recv: Tag,
        storage: task::raw::Streams<'task, 'brand, 'd, Flat, ID, Case, &'task mut [u32; TOTAL]>,
        handler: Handler<'_, 'env, 'd, K, S>,
    ) -> (
        ControlFlow<numbers::ErrorCode>,
        ControlTurn<crate::conn::DataBlock>,
    )
    where
        'd: 'env,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        Q::Head: request::Read<Q>,
        G: Guard<S>,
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
                flow::raw::Receiver<'d, C::Buffer, Infallible, Infallible, admit::Buffered>,
                mem::MaybeUninit<response::Head<'d>>,
                Tag,
                G,
                S,
                O,
                F,
                event::Retirement,
                conn::Id<'d, ID>,
                M,
                P,
                false,
            >(input, method, *handler.state, ledger, carrier, turn)
        } {
            Ok(input) => input,
            Err(control) => return (control, ControlTurn::idle()),
        };
        let mut input = match unsafe {
            seed::raw::request::<Self::Incoming, Q, C, Tag, O, F, conn::Id<'d, ID>, M, P, true>(
                input, ids, recv, ledger, carrier, turn,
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
                    row, value, ledger, carrier, handler, turn.mode,
                )
        };
        (ControlFlow::Continue(()), turn)
    }
}
