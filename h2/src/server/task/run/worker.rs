use crate::{
    conn::event,
    frame::numbers,
    server::{
        self, Selected, lane,
        response::{self, opening::Opening},
        task::{
            Connection, Guarded, Phase, Product, Resources, Tasks, WORK_LANES, identify,
            input::{admit::opened, seed},
            registry,
            works::{self, BUILD_LANE},
        },
    },
};
use dope::{
    core::driver::{
        Local,
        route::Identity,
        schedule::{app::Permit, clock::timer::Timer, ready::node::owner},
    },
    manifold::network::listener::conn,
};
use o3::{buffer::resident::bound, depot::array::Index};
use sark_core::{
    body::{self, admit, credit, flow},
    http::{
        field::metadata::section::{rules, state::decode::Head},
        method::Method,
    },
    life::{self, exchange, session::report::Close},
    manifold::{
        deadline::control::Transitions,
        schedule::ControlTurn,
        server::drain::Progress,
        task::{Charge, Handler, Storage, app::Owners, entry},
    },
    request::{self, Id, Seq},
    route::{self, guard::Guard},
};
use std::{convert::Infallible, ops::ControlFlow, pin::Pin};

pub trait Worker<'d, ID: Identity + 'd>:
    super::Select<'d, ID, WORK_LANES, Evidence = event::Retirement>
    + Owners<server::Target<'d, ID>>
    + Sized
{
    type Plan: rules::Policy;
    type Egress: bound::Bound + 'd;
    type Task;
    type Work: works::Schedule<'d, ID, Self>;

    fn task_count(index: &Self::Index) -> usize;

    fn take_task<'a>(
        registry: &'a mut Self::Registry,
        index: &mut Self::Index,
        key: crate::Key,
    ) -> Option<registry::Removed<'a, Self::Task>>;

    fn close_tasks<O: credit::Origin, M: life::Mode<conn::Id<'d, ID>, crate::Key>>(
        self: Pin<&mut Self>,
        registry: &mut Self::Registry,
        index: &mut Self::Index,
        requests: &mut super::Book<'_, Self::Incoming<O>, O, WORK_LANES>,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
        close: Option<&mut Close>,
    );

    fn wake(self: Pin<&mut Self>, scope: owner::Scope<server::Target<'d, ID>>);

    fn cancel<M: life::Mode<conn::Id<'d, ID>, crate::Key>>(
        self: Pin<&mut Self>,
        task: registry::Removed<'_, Self::Task>,
        call: exchange::Id<conn::Id<'d, ID>, crate::Key>,
        mode: &mut M,
    );

    fn released<F, M>(
        router: &mut works::Router<'_, Self, Self::Registry, Self::Index>,
        conn: &mut Connection<'d, F>,
        call: exchange::Id<conn::Id<'d, ID>, crate::Key>,
        code: numbers::ErrorCode,
        mode: &mut M,
    ) where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, crate::Key, Observer: Transitions<crate::Key>>,
    {
        response::retire::<_, _, true, false>(
            conn.egress(),
            call.connection(),
            call.stream(),
            mode,
            code,
        );
        Self::reject(router, call, mode);
    }

    fn reject<M: life::Mode<conn::Id<'d, ID>, crate::Key>>(
        router: &mut works::Router<'_, Self, Self::Registry, Self::Index>,
        call: exchange::Id<conn::Id<'d, ID>, crate::Key>,
        mode: &mut M,
    ) {
        if let Some(task) = Self::take_task(router.registry, router.index, call.stream()) {
            router.core.as_mut().cancel(task, call, mode);
        }
        call.retire(mode, life::Outcome::Rejected);
    }

    fn drive_tasks<'work, O: credit::Origin, X>(
        self: Pin<&mut Self>,
        turn: &mut super::Turn<'_, 'work, 'd, X>,
        carrier: &mut Connection<'d, X::Fields>,
        requests: &mut super::Book<'_, Self::Incoming<O>, O, WORK_LANES>,
        table: &mut Self::Registry,
        index: &mut Self::Index,
        driver: &mut Local<'d>,
    ) -> (Progress, bool)
    where
        X: lane::Plan<'d, Conn = conn::Id<'d, ID>>;

    fn begin<O: credit::Origin, X>(
        router: &mut works::Router<'_, Self, Self::Registry, Self::Index>,
        head: Head<Self::Plan>,
        opening: &mut super::Opening<'_, '_, '_, '_, 'd, Self::Incoming<O>, O, X>,
        permit: Permit<'_, 'd>,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        X: lane::Plan<
                'd,
                Conn = conn::Id<'d, ID>,
                Fields = Self::Plan,
                Evidence = event::Retirement,
            >;

    fn begin_prefix<
        O: credit::Origin,
        M: super::Fallback,
        X,
        const PREFIX: usize,
        S: rules::RawSelection,
    >(
        router: &mut works::Router<'_, Self, Self::Registry, Self::Index>,
        head: Head<rules::RetainRaw<PREFIX, S>>,
        opening: &mut super::Opening<'_, '_, '_, '_, 'd, Self::Incoming<O>, O, X>,
        permit: Permit<'_, 'd>,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        X: lane::Plan<
                'd,
                Conn = conn::Id<'d, ID>,
                Fields = rules::RetainRaw<PREFIX, S>,
                Evidence = event::Retirement,
            >;

    fn open<'row, 'slot, P, Q, O, F, M, Case, const CASE: usize>(
        mut row: Selected<'row, Self::Incoming<O>, WORK_LANES>,
        ledger: &mut credit::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        storage: super::Streams<'slot, 'd, P, ID, Case, &'slot mut <P::Value as Storage>::Quotas>,
        mode: &mut M,
    ) where
        Self::Incoming<O>: Opening<CASE, credit::Loan<Product<'d, Q, admit::Open>, O>>,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible>,
        F: rules::Policy,
        P: entry::Scope<'d, Target = server::Target<'d, ID>, Value: Storage>,
        M: life::Mode<conn::Id<'d, ID>, crate::Key, Observer: Transitions<crate::Key>>,
    {
        let call = identify(storage.connection, row.key());
        let progress = flow::Codec::poll_open(
            row.get_mut().open_mut().body(),
            ledger,
            &mut mode.body(call),
            body::DEFAULT_BUILD_STEP_BUDGET,
        );
        opened::<ID, Self::Incoming<O>, P, Case, Q::Codec, _, _, _>(
            row, progress, ledger, carrier, storage, mode,
        );
    }

    fn guard_open<'row, Q, G, S, O, X, const CASE: usize>(
        selected: Guarded<'row, 'd, Self::Incoming<O>, Q, O, admit::Open>,
        method: &Method,
        app: &S,
        ids: &Seq<'d>,
        (ledger, carrier, turn): Resources<'_, '_, '_, 'd, &mut credit::Ledger<'_, O>, X>,
    ) -> ControlFlow<numbers::ErrorCode>
    where
        Self::Incoming<O>: Opening<CASE, credit::Loan<Product<'d, Q, admit::Open>, O>>,
        Q: route::Own<'d, Infallible, Infallible>,
        Q::Head: request::Read<Q>,
        G: Guard<S>,
        O: credit::Origin,
        X: lane::Plan<'d, Conn = conn::Id<'d, ID>, Evidence = event::Retirement>,
    {
        match seed::request::<_, Q, G, S, _, X, admit::Open, admit::Open>(
            selected, method, app, ids, ledger, carrier, turn,
        ) {
            Ok((row, value)) => {
                let pending = !value.get().body.is_empty();
                let mut row = row.insert(Self::Incoming::<O>::from_open(value));
                if pending {
                    row.move_to_back(Index::at::<BUILD_LANE>());
                }
                ControlFlow::Continue(())
            }
            Err(control) => control,
        }
    }

    fn guard_end<
        'row,
        'task,
        'env,
        Q,
        G,
        O,
        P,
        Case,
        Future,
        S,
        K,
        X,
        const TOTAL: usize,
        const QUOTA: usize,
        const CASE: usize,
    >(
        selected: Guarded<'row, 'd, Self::Incoming<O>, Q, O, admit::Buffered>,
        method: &Method,
        ids: &Seq<'d>,
        storage: Tasks<'task, 'd, P, ID, Case, TOTAL>,
        handler: Handler<'_, 'env, 'd, K, S>,
        (ledger, carrier, turn): Resources<'_, '_, '_, 'd, &mut credit::Ledger<'_, O>, X>,
    ) -> (
        ControlFlow<numbers::ErrorCode>,
        ControlTurn<crate::conn::DataBlock>,
    )
    where
        Self::Incoming<O>: Phase<CASE, credit::Loan<Product<'d, Q, admit::Finished>, O>>,
        'd: 'env,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible>,
        Q::Head: request::Read<Q>,
        G: Guard<S>,
        P: entry::Scope<'d, Target = server::Target<'d, ID>>,
        P::Value: Storage<Quotas = [u32; TOTAL]> + From<entry::Future<Case, Future, Id<'d>>>,
        Case: Charge<[u32; TOTAL], QUOTA>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        X: lane::Plan<'d, Conn = conn::Id<'d, ID>, Evidence = event::Retirement>,
    {
        let (row, value) = match seed::request::<_, Q, G, S, _, X, admit::Buffered, admit::Finished>(
            selected,
            method,
            *handler.state,
            ids,
            ledger,
            carrier,
            turn,
        ) {
            Ok(ready) => ready,
            Err(control) => return (control, ControlTurn::idle()),
        };
        let turn = storage.finished::<_, Q, O, Future, S, K, X::Fields, X::Mode, QUOTA, CASE>(
            row,
            value,
            ledger,
            (carrier, turn.mode),
            handler,
        );
        (ControlFlow::Continue(()), turn)
    }
}
