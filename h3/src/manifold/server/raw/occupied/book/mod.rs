use crate::{
    conn::{event::Cancellation, io::replies::Pending},
    frame::ErrorCode,
    manifold::{
        Phase,
        requests::{self, Error, exchange::Stop},
        server::{
            self, failure, lane::Plan, rotation, session::retire, startup, task::ingress::head,
        },
    },
};
use dope_quic::{
    conn::{id, scope, stream::resident::Handle},
    stream::{Recv, release},
    wire::stream,
};
use o3::{alloc, buffer::segments};
use sark_core::{
    body::credit,
    deadline::timeline::Transition,
    life::{self, Mode as _, Outcome, audit::Snapshot, exchange},
    manifold::stream::Boundary,
};
use sark_http::field::metadata::section::state::decode;
use std::{pin::Pin, ptr};

mod entries;
pub(in crate::manifold::server::raw) use entries::{Entries, Payload, Reserved, Row, Slot};

pub(in crate::manifold) struct Book<
    'd,
    A: server::raw::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> {
    pub(in crate::manifold) entries: Entries<'d, A, M, ID>,
    pub(in crate::manifold) body_credit: credit::raw::Account,
    pub(in crate::manifold::server::raw) buffers: server::raw::Buffers<'d>,
}

impl<'d, A: server::raw::Application<'d, ID>, M: release::Mode, const ID: u8> Book<'d, A, M, ID> {
    pub(in crate::manifold) fn try_new(plan: &startup::Setup) -> Result<Self, alloc::Error> {
        let cap = plan.chunks.get();
        Ok(Self {
            entries: Entries::try_new(plan.rows, plan.requests)?,
            body_credit: credit::raw::Account::new(),
            buffers: server::raw::Buffers {
                request: plan.request,
                connection: plan.connection,
                segments: segments::raw::Inbox::try_new(segments::Plan {
                    segments: cap,
                    chains: cap / 2,
                })?,
            },
        })
    }

    pub(in crate::manifold) fn begin<'scope, X, L>(
        &mut self,
        owner: Option<requests::Identity>,
        boundary: Boundary,
        head: decode::Head<A::Plan>,
        app: &A,
        rotation: &mut L,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
    ) where
        X: Plan<'d, ID, App = A, Retention = M>,
        L: rotation::State<'d>,
    {
        let Some(live) = self.entries.resolve(owner, boundary == Boundary::End) else {
            return failure::unbound(native.life, native.conn, owner);
        };
        let id = live.id();
        let mut reserved = match live.entry.phase() {
            Phase::Reserved => server::raw::Reserved { entry: live },
            Phase::Stopped => {
                if boundary == Boundary::End {
                    if native
                        .deadline
                        .stage(id.entry(), Transition::InputFinished, native.now)
                        .is_err()
                    {
                        return native.close(ErrorCode::Internal);
                    }
                    live.remove::<true>();
                    if let Err(code) = retire::removed(
                        native.h3,
                        native.deadline,
                        native.now,
                        native.conn,
                        id,
                        false,
                    ) {
                        native.close(code);
                    }
                }
                return;
            }
            _ => return native.close(ErrorCode::Internal),
        };
        if let Err(rotation::Admission::Draining { .. }) = rotation.admit(id.stream_id()) {
            return reserved
                .entry
                .reject_input(ErrorCode::RequestRejected, native);
        }
        reserved.entry.method = head.control().method();
        self.body_credit.scope(|mut ledger| {
            let root = reserved.input(&ledger);
            A::h3_begin(
                app,
                head,
                root,
                &mut ledger,
                &self.buffers,
                native,
                boundary,
            );
        });
    }

    /// Consumes every entry and its credit and queue roots before certifying closure.
    pub(in crate::manifold) fn drain_owned<C: Copy, O>(
        self,
        app: Pin<&mut A>,
        life: &mut O,
        handle: C,
    ) -> Snapshot
    where
        O: life::Mode<C, stream::Id, Retention = M>,
    {
        let Self {
            entries,
            body_credit: mut credit,
            ..
        } = self;
        let residual = credit.scope(|mut ledger| entries.drain(&mut ledger, app, life, handle));
        let held = credit.retained();
        Snapshot::default().request(
            residual.entries,
            held.bytes(),
            held.chunks().into_raw() as usize,
            residual.ready,
        )
    }

    pub(in crate::manifold) fn retire<'scope, X>(
        &mut self,
        id: requests::Id,
        mut app: Pin<&mut A>,
        outcome: Outcome,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
    ) where
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        use crate::manifold::server::raw::Entry;
        let mut selected = match self.entries.entry(id) {
            Ok(selected) => selected,
            Err(error) => return native.close(error.code()),
        };
        let flow = exchange::Id::new(native.handle, id.stream_id());
        'released: {
            let slot = selected.slot;
            let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
            match unsafe { &mut *place } {
                Entry::Incoming(input) => {
                    let proof = native.life.body(flow);
                    let released = self.body_credit.scope(|mut ledger| {
                        let loan = unsafe { ledger.bind_mut(input) };
                        unsafe { server::raw::stop(place) };
                        let loan = unsafe { loan.into_slot() };
                        let result = A::release(loan).try_abandon(&mut ledger, proof);
                        selected.remove::<true>();
                        result.map_err(Error::from)
                    });
                    if let Err(error) = released {
                        return native.close(error.code());
                    }
                    break 'released;
                }
                entry @ (Entry::Reserved | Entry::Responding(_) | Entry::Duplex(_)) => {
                    let proof = native.life.body(flow);
                    *entry = Entry::Stopped;
                    selected.remove::<true>();
                    drop(proof);
                    break 'released;
                }
                Entry::Stopped => {
                    let proof = native.life.body(flow);
                    selected.remove::<true>();
                    drop(proof);
                    if let Err(code) = retire::removed(
                        native.h3,
                        native.deadline,
                        native.now,
                        native.conn,
                        id,
                        false,
                    ) {
                        native.close(code);
                    }
                    return;
                }
                _ => {
                    selected.idle();
                    let staged = unsafe { Entry::release(place, app.as_mut(), native.life, flow) };
                    if let Some(initial) = staged {
                        Pending::discard(initial, native.h3.h3_mut().reply(), (id.target(), None));
                    }
                }
            }

            selected.remove::<false>();
        }
        let retired = retire::removed(
            native.h3,
            native.deadline,
            native.now,
            native.conn,
            id,
            false,
        );
        flow.retire(native.life, outcome);
        if let Err(code) = retired {
            native.close(code);
        }
    }

    pub(in crate::manifold) fn stop<
        'scope,
        L: rotation::Policy<'d>,
        E,
        O,
        B,
        const SEND_STOP: bool,
    >(
        state: &mut server::Session<'d, A, ID, L, E, M>,
        id: requests::Id,
        mut app: Pin<&mut A>,
        life: &mut O,
        conn: &mut scope::Access<'scope, 'd, ID, B>,
        (resident, cancel): (Handle<'scope>, Option<Cancellation>),
        flow: exchange::Id<id::Handle<id::Driver<'d>, ID>, stream::Id>,
    ) -> Result<Stop, Error>
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>,
        B: Recv,
    {
        use crate::manifold::server::raw::Entry;
        state.requests.body_credit.scope(|mut ledger| {
            let proof = life.body(flow);
            let mut selected = state.requests.entries.entry(id)?;
            let slot = selected.slot;
            let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
            match unsafe { &mut *place } {
                Entry::Stopped => {
                    drop(proof);
                    server::raw::stop_stream::<_, ID, SEND_STOP>(conn, resident, id.stream_id());
                    return Ok(Stop::Ignored);
                }
                entry @ (Entry::Reserved | Entry::Responding(_)) => {
                    *entry = Entry::Stopped;
                    selected.stop();
                    drop(proof);
                    server::raw::stop_stream::<_, ID, SEND_STOP>(conn, resident, id.stream_id());
                    return Ok(Stop::Exchange(0));
                }
                Entry::Duplex(state) => {
                    let state = unsafe { server::raw::withdraw(place, state) };
                    use crate::Source;
                    let bytes = state.input.into_buffer().len();
                    selected.stop();
                    drop(proof);
                    server::raw::stop_stream::<_, ID, SEND_STOP>(conn, resident, id.stream_id());
                    return Ok(Stop::Exchange(bytes));
                }
                Entry::Incoming(input) => {
                    let loan = unsafe { ledger.bind_mut(input) };
                    unsafe { server::raw::stop(place) };
                    let loan = unsafe { loan.into_slot() };
                    let result = A::release(loan).try_abandon(&mut ledger, proof);
                    selected.stop();
                    result.map_err(requests::Error::from)?;
                    server::raw::stop_stream::<_, ID, SEND_STOP>(conn, resident, id.stream_id());
                    return Ok(Stop::Exchange(0));
                }
                _ => {}
            }
            drop(proof);
            server::raw::stop_stream::<_, ID, SEND_STOP>(conn, resident, id.stream_id());
            selected.idle();
            if let Some(initial) = unsafe { Entry::release(place, app.as_mut(), life, flow) } {
                Pending::discard(initial, state.h3.h3_mut().reply(), (id.target(), cancel));
            }
            if selected.finished {
                selected.remove::<false>();
            }
            Ok(Stop::Task)
        })
    }
}
