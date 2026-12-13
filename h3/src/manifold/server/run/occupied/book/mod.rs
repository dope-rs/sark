use crate::{
    conn::{event::Cancellation, io::replies::Pending},
    frame::ErrorCode,
    manifold::{
        self, Phase,
        requests::{self, Error, exchange::Stop},
        server::{
            failure, lane::Plan, rotation, run, session::retire, startup, task::ingress::head,
        },
    },
};
use dope_quic::{
    conn::{id, scope, stream::resident::Handle},
    stream::{Recv, release},
    wire::stream,
};
use o3::{alloc, buffer::segments, depot::array::Index};
use sark_core::{
    body::credit,
    deadline::timeline::Transition,
    life::{self, Mode as _, Outcome, audit::Snapshot, exchange},
    manifold::stream::Boundary,
};
use sark_http::field::metadata::{block, section::state::decode};
use std::pin::Pin;

mod entries;
pub(in crate::manifold) use entries::Entries;
pub(in crate::manifold::server::run) use entries::Slot;

pub(super) const LANES: usize = 2;

pub(super) const fn lane_index<const WAIT: bool>() -> Index<LANES> {
    if WAIT {
        Index::at::<1>()
    } else {
        Index::at::<0>()
    }
}

pub(in crate::manifold) struct Book<'d, A: run::Application<'d, ID>, M: release::Mode, const ID: u8>
{
    pub(in crate::manifold) account: credit::Account<'d, Self>,
    pub(in crate::manifold::server::run) buffers: run::Buffers<'d>,
}

impl<'d, A: run::Application<'d, ID>, M: release::Mode, const ID: u8> credit::Family
    for Book<'d, A, M, ID>
{
    type Rows<O: credit::Origin> = Entries<'d, A, M, ID, O>;
}

impl<'d, A: run::Application<'d, ID>, M: release::Mode, const ID: u8> Book<'d, A, M, ID> {
    pub(in crate::manifold) fn try_new(plan: &startup::Setup) -> Result<Self, alloc::Error> {
        let cap = plan.chunks.get();
        Ok(Self {
            account: credit::Account::<Self>::try_new(|_origin| {
                Entries::try_new(
                    plan.protocol.ready_plan(),
                    plan.protocol.stream_plan().capacity(),
                )
            })?,
            buffers: run::Buffers {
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
        self.account.enter(|entries, mut ledger| {
            let Some(live) = entries.resolve(owner, boundary == Boundary::End) else {
                return failure::unbound(native.life, native.conn, owner);
            };
            let id = live.id();
            let mut reserved = match live.entry.phase() {
                Phase::Reserved => run::Input { live },
                Phase::Stopped => {
                    if boundary == Boundary::End {
                        if native
                            .deadline
                            .stage(id.entry(), Transition::InputFinished, native.now)
                            .is_err()
                        {
                            return native.close(ErrorCode::Internal);
                        }
                        live.remove();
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
                    .live
                    .reject_input(ErrorCode::RequestRejected, native);
            }
            reserved.live.method = head.control().method();
            A::h3_begin(
                app,
                head,
                reserved,
                &mut ledger,
                &self.buffers,
                native,
                boundary,
            );
        });
    }

    /// Consumes every entry and its credit and queue roots before certifying closure.
    pub(in crate::manifold) fn drain_owned<C: Copy, O>(
        mut self,
        app: Pin<&mut A>,
        life: &mut O,
        handle: C,
    ) -> Snapshot
    where
        O: life::Mode<C, stream::Id, Retention = M>,
    {
        let residual = self
            .account
            .enter(|entries, mut ledger| entries.drain(&mut ledger, app, life, handle));
        let held = self.account.retained();
        Snapshot::default().request(
            residual.entries,
            held.bytes(),
            held.chunks().into_raw() as usize,
            residual.ready,
        )
    }

    pub(in crate::manifold) fn retire<'scope, X, O: credit::Origin>(
        selected: run::Occupied<'_, 'd, A, M, ID, O>,
        ledger: &mut credit::Ledger<'_, O>,
        app: Pin<&mut A>,
        outcome: Outcome,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
    ) where
        X: Plan<'d, ID, App = A, Retention = M>,
    {
        use crate::manifold::server::run::Entry;
        let id = selected.id();
        let flow = exchange::Id::new(native.handle, id.stream_id());
        let retire = match selected.row.remove().entry {
            Entry::Incoming(input) => {
                let proof = native.life.body(flow);
                if let Err(error) = A::release::<O>(input).try_abandon(ledger, proof) {
                    return native.close(Error::from(error).code());
                }
                true
            }
            entry @ (Entry::Reserved | Entry::Responding(_) | Entry::Duplex(_)) => {
                let proof = native.life.body(flow);
                drop(entry);
                drop(proof);
                true
            }
            Entry::Stopped => {
                drop(native.life.body(flow));
                false
            }
            active => {
                if let Some(initial) = active.release(app, native.life, flow) {
                    Pending::discard(&initial, native.h3.h3_mut().reply(), (id.target(), None));
                }
                true
            }
        };
        let retired = retire::removed(
            native.h3,
            native.deadline,
            native.now,
            native.conn,
            id,
            false,
        );
        if retire {
            flow.retire(native.life, outcome);
        }
        if let Err(code) = retired {
            native.close(code);
        }
    }

    pub(in crate::manifold) fn stop<'scope, L, B, const SEND_STOP: bool, O: credit::Origin>(
        mut selected: run::Occupied<'_, 'd, A, M, ID, O>,
        (h3, ledger): (
            &mut manifold::Session<'d, A::Plan, block::Plan>,
            &mut credit::Ledger<'_, O>,
        ),
        app: Pin<&mut A>,
        life: &mut L,
        conn: &mut scope::Access<'scope, 'd, ID, B>,
        (resident, cancel): (Handle<'scope>, Option<Cancellation>),
        flow: exchange::Id<id::Handle<id::Driver<'d>, ID>, stream::Id>,
    ) -> Result<(Stop, bool), Error>
    where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>,
        B: Recv,
    {
        use crate::manifold::server::run::Entry;
        let proof = life.body(flow);
        let (stop, fate) = 'stopped: {
            let result = match selected.entry.take() {
                Entry::Stopped => {
                    drop(proof);
                    (Stop::Ignored, head::Retirement::Retained)
                }
                Entry::Reserved | Entry::Responding(_) => {
                    let fate = selected.stop(false);
                    drop(proof);
                    (Stop::Exchange(0), fate)
                }
                Entry::Duplex(state) => {
                    use crate::Source;
                    let bytes = state.input.into_buffer().len();
                    let fate = selected.stop(false);
                    drop(proof);
                    (Stop::Exchange(bytes), fate)
                }
                Entry::Incoming(input) => {
                    let released = A::release::<O>(input).try_abandon(ledger, proof);
                    let fate = selected.stop(false);
                    released?;
                    (Stop::Exchange(0), fate)
                }
                active => {
                    drop(proof);
                    run::stop_stream::<_, ID, SEND_STOP>(conn, resident, resident.id());
                    if let Some(initial) = active.release(app, life, flow) {
                        Pending::discard(
                            &initial,
                            h3.h3_mut().reply(),
                            (selected.id().target(), cancel),
                        );
                    }
                    break 'stopped (Stop::Task, selected.stop(false));
                }
            };
            run::stop_stream::<_, ID, SEND_STOP>(conn, resident, resident.id());
            result
        };
        Ok((stop, matches!(fate, head::Retirement::Removed { .. })))
    }
}
