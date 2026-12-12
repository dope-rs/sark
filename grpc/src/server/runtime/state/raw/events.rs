use crate::{
    Code, FieldPlan, Retained,
    protocol::{request, section::Destination},
    server::{
        Connection, SEMANTIC, call,
        runtime::{run::Failure, state},
    },
};
use dope::{
    core::driver::{
        route::Identity,
        schedule::{app::Permit, clock},
    },
    manifold::network::listener::conn::Id,
};
use o3::{
    base::time::Positive,
    buffer::{resident, storage::Shared},
    depot::index::{self, set},
};
use sark_core::{
    life::{
        self, Mode as _, exchange,
        session::report::{Report, Scope},
    },
    manifold::{self, schedule, stream::Boundary},
};
use sark_h2::{
    conn::{self, event, machine::ready},
    frame::numbers::ErrorCode,
    server::{
        app, lane,
        task::{
            self,
            works::{self, events},
        },
    },
    stream::Key,
};
use sark_http::field::metadata::block;
use sark_http::field::metadata::section::{
    rules::{RawSelection, RejectPush},
    state::decode::Head,
};
use std::{marker::PhantomData, ops::ControlFlow, ptr};

pub(super) trait Storage<'a, 'bank, 'd, G: call::raw::Application<'d>>: Sized {
    type Open: Default;
    fn current(&mut self) -> Option<&mut state::raw::Store<'bank, 'd, G>>;
    fn open(self) -> Result<&'a mut state::raw::Store<'bank, 'd, G>, state::Error>;
    fn opened(_: &'a mut state::raw::Store<'bank, 'd, G>) -> Self::Open {
        Self::Open::default()
    }
}

impl<'a, 'bank, 'd, G: call::raw::Application<'d>> Storage<'a, 'bank, 'd, G>
    for &'a mut state::raw::Store<'bank, 'd, G>
{
    type Open = ();
    fn current(&mut self) -> Option<&mut state::raw::Store<'bank, 'd, G>> {
        Some(self)
    }
    fn open(self) -> Result<&'a mut state::raw::Store<'bank, 'd, G>, state::Error> {
        Ok(self)
    }
}

pub(super) struct Cold<'a, 'bank, 'd, G: call::raw::Application<'d>>(
    pub(super) &'a mut state::raw::Active<'bank, 'd, G>,
);

impl<'a, 'bank, 'd, G: call::raw::Application<'d>> Storage<'a, 'bank, 'd, G>
    for Cold<'a, 'bank, 'd, G>
{
    type Open = Option<&'a mut state::raw::Store<'bank, 'd, G>>;
    fn current(&mut self) -> Option<&mut state::raw::Store<'bank, 'd, G>> {
        None
    }
    fn open(self) -> Result<&'a mut state::raw::Store<'bank, 'd, G>, state::Error> {
        let store = state::raw::Store::try_new(&self.0.lease, self.0.capacity)?;
        Ok(self.0.store.insert(store))
    }
    fn opened(store: &'a mut state::raw::Store<'bank, 'd, G>) -> Self::Open {
        Some(store)
    }
}

pub(super) struct Service<'a, 'bank, 'd, G: call::raw::Application<'d>, S> {
    pub(super) now: clock::Moment<'d>,
    pub(super) storage: S,
    pub(super) store: PhantomData<&'a mut state::raw::Store<'bank, 'd, G>>,
}

impl<'a, 'bank, 'd, G, S> Service<'a, 'bank, 'd, G, S>
where
    G: call::raw::Application<'d>,
    S: Storage<'a, 'bank, 'd, G>,
{
    fn begin<E: event::Evidence, O: Copy>(
        self,
        native: &mut Connection<'d, E, impl RawSelection>,
        key: Key,
        boundary: Boundary,
        head: Retained,
        owner: O,
        report: &mut impl Report<O, Key, conn::Error>,
    ) -> Result<S::Open, Failure> {
        let store = self.storage.open().map_err(Failure::Build)?;
        let (marked, limits) = (store.readyset, store.limits);
        'admit: {
            let ready = match marked.try_entry(index::Ordinal::new(manifold::raw::Key::slot(key))) {
                Ok(ready) => ready,
                Err(cause) => return Err(Failure::Readiness { key, cause }),
            };
            let selected = match store.rows.select(key) {
                Ok(selected) => selected,
                Err(error) => {
                    drop(head);
                    native.egress().cancel(key, ErrorCode::InternalError);
                    let (active, limit) = match error {
                        schedule::Insert::Occupied { .. } => break 'admit,
                        schedule::Insert::Excluded { capacity, .. } => (store.rows.len(), capacity),
                        schedule::Insert::Full { used, limit, .. } => (used, limit),
                    };
                    let failure = if active >= limit {
                        Failure::Capacity {
                            stream: key,
                            active,
                            limit,
                        }
                    } else {
                        Failure::Occupied { stream: key }
                    };
                    app::Error::Application(failure)
                        .report(report, Scope::Exchange(exchange::Id::new(owner, key)));
                    break 'admit;
                }
            };
            let head = request::Head::from_owner(head);
            let vacant = match selected {
                ControlFlow::Break((row, full)) => {
                    let code = match head {
                        Err(error) => error.code(),
                        Ok(_) if full => Code::ResourceExhausted,
                        Ok(_) => Code::Internal,
                    };
                    let call = state::raw::Row {
                        io: &mut store.io,
                        row,
                        ready,
                        limits,
                    };
                    call.fail::<false, _>(native, code);
                    break 'admit;
                }
                ControlFlow::Continue(vacant) => vacant,
            };
            let head = match head {
                Ok(head) => head,
                Err(error) => {
                    call::raw::State::reject(vacant, error.code());
                    break 'admit;
                }
            };
            let deadline = match head.timeout() {
                Some(timeout) => match Positive::try_new(timeout) {
                    Ok(timeout) => store.io.try_deadline(key, self.now, timeout),
                    Err(_) => Err(Code::DeadlineExceeded),
                },
                None => Ok(()),
            };
            if let Err(code) = deadline {
                call::raw::State::reject(vacant, code);
                break 'admit;
            }
            match G::route(head) {
                Ok(route) => {
                    call::raw::State::begin(vacant, route, limits.bytes(), boundary);
                    if matches!(boundary, Boundary::End) {
                        ready.set(set::Id::at::<SEMANTIC>());
                    }
                }
                Err(code) => call::raw::State::reject(vacant, code),
            }
        }
        Ok(S::opened(store))
    }

    pub(super) fn dispatch<O: Copy>(
        mut self,
        mut ready: ready::raw::Incoming<
            '_,
            'd,
            block::Plan,
            FieldPlan,
            Shared<resident::State<'d>>,
            RejectPush,
            event::Ignore,
        >,
        owner: O,
        report: &mut impl Report<O, Key, conn::Error>,
    ) -> Result<S::Open, Failure> {
        match unsafe { ready.get_mut() } {
            event::Event::Head {
                stream_id: key,
                head,
                boundary,
            } => {
                let (key, boundary, head) = (*key, *boundary, unsafe { ptr::read(head) });
                let native =
                    unsafe { ready.finish::<false>((boundary == Boundary::End).then_some(key)) };
                return self.begin(native, key, boundary, head.into_parts().0, owner, report);
            }
            event::Event::Data {
                stream_id: key,
                data,
                boundary,
            } if let Some(store) = self.storage.current() => {
                let (key, boundary, data) = (*key, *boundary, unsafe { ptr::read(data) });
                let native =
                    unsafe { ready.finish::<false>((boundary == Boundary::End).then_some(key)) };
                if let Some(mut call) = store.call(key) {
                    let staged = call.stage(data, boundary);
                    call.staged(native, staged);
                }
            }
            event::Event::Trailers {
                stream_id: key,
                head,
                boundary,
            } if let Some(store) = self.storage.current() => {
                let (key, boundary, head) = (*key, *boundary, unsafe { ptr::read(head) });
                let native =
                    unsafe { ready.finish::<false>((boundary == Boundary::End).then_some(key)) };
                if let Some(call) = store.call(key) {
                    call.trailers(native, head.into_parts().0, boundary);
                }
            }
            event::Event::StreamReset { stream_id: key, .. }
                if let Some(store) = self.storage.current() =>
            {
                let key = *key;
                let native = unsafe { ready.finish::<true>(Some(key)) };
                if let Some(mut call) = store.call(key) {
                    call.clear::<false, _>(native);
                    call.row.discard();
                }
            }
            _ => {
                ready.discard();
            }
        }
        Ok(S::Open::default())
    }
}

impl<'a, 'bank, 'd, G, ID, C, X, S> events::raw::Routes<'d, ID, C, X>
    for Service<'a, 'bank, 'd, G, S>
where
    ID: Identity + 'd,
    G: call::raw::Application<'d>,
    C: task::raw::Worker<'d, ID>,
    X: lane::Plan<
            'd,
            Conn = Id<'d, ID>,
            Fields = FieldPlan<Destination>,
            Evidence = event::Retirement,
        >,
    S: Storage<'a, 'bank, 'd, G>,
{
    type Error = app::Error<Failure>;
    type Open = S::Open;
    type Stream<'r>
        = state::raw::Row<'r, 'd, G>
    where
        Self: 'r;

    fn stream(&mut self, key: Key) -> Option<Self::Stream<'_>> {
        self.storage.current()?.call(key)
    }
    fn head(
        self,
        head: Head<FieldPlan<Destination>>,
        opening: &mut task::raw::Opening<'_, '_, '_, 'd, C::Incoming, X>,
        permit: Permit<'_, 'd>,
        router: &mut works::Router<'_, C, C::Registry, C::Index>,
    ) -> Result<Self::Open, Self::Error> {
        let key = opening.key();
        if matches!(head.selection(), Destination::Grpc) {
            let boundary = opening.boundary();
            self.begin(
                opening.native,
                key,
                boundary,
                head.into_parts().0,
                opening.turn.owner,
                opening.turn.report,
            )
            .map_err(app::Error::Application)
        } else {
            opening
                .turn
                .mode
                .observe(life::Event::ExchangeOpened(exchange::Id::new(
                    opening.turn.owner,
                    key,
                )));
            if let ControlFlow::Break(code) = C::begin_prefix(router, head, opening, permit)? {
                opening
                    .book
                    .rejected(opening.native, router, key, code, opening.turn);
            }
            Ok(S::Open::default())
        }
    }
}
