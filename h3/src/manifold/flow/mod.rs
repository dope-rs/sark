use sark_http::field::metadata::section::rules;
mod egress;
mod ingress;
pub(in crate::manifold) mod report;

use std::num::NonZero;

use conn::{
    scope,
    stream::{recv::credit, resident},
};
use dope_quic::{conn, stream, wire::stream::Id};
pub use egress::Egress;
pub use ingress::Ingress;
use resident::{Handle, Local, Owner};
use sark_core::{
    life::{self, mode},
    manifold::stream::Boundary,
};
use send::admit;
use stream::send;

use crate::{
    conn::io::write::Gate,
    link::{self, Flush, Receive},
    manifold::{self, credits, owners},
};

pub struct Transport<
    'd,
    'a,
    'scope,
    const ID: u8,
    B: stream::Recv = Vec<u8>,
    const RECONCILE: bool = false,
> {
    pub(super) scope: &'a mut scope::Access<'scope, 'd, ID, B, RECONCILE>,
    credits: &'a mut credits::Ledger,
    owner: Owner<'scope>,
    receive_handle: Option<Handle<'scope>>,
}

pub struct Credit<'scope> {
    id: Id,
    inner: credit::Credit<'scope>,
}

impl<'d, 'a, 'scope, const ID: u8, B: stream::Recv, const RECONCILE: bool>
    Transport<'d, 'a, 'scope, ID, B, RECONCILE>
{
    pub(super) fn new(
        scope: &'a mut scope::Access<'scope, 'd, ID, B, RECONCILE>,
        ledger: &'a mut credits::Ledger,
        owner: Owner<'scope>,
        recv: Option<Handle<'scope>>,
    ) -> Self {
        Self {
            scope,
            credits: ledger,
            owner,
            receive_handle: recv,
        }
    }

    fn pump<P, C, O>(
        &mut self,
        h3: &mut crate::conn::Connection<'d, P>,
        life: &mut O,
        handle: C,
    ) -> Result<report::Report, manifold::Error>
    where
        P: rules::Policy,
        C: Copy,
        O: life::Mode<C, Id>,
        B: stream::Retain<'d>,
    {
        if O::ENABLED {
            self.pump_as::<P, C, O>(h3, life, handle)
        } else {
            self.pump_as::<P, (), mode::Disabled>(h3, &mut mode::Disabled, ())
        }
    }

    fn pump_as<P, C, O>(
        &mut self,
        h3: &mut crate::conn::Connection<'d, P>,
        life: &mut O,
        handle: C,
    ) -> Result<report::Report, manifold::Error>
    where
        P: rules::Policy,
        C: Copy,
        O: life::Mode<C, Id>,
        B: stream::Retain<'d>,
    {
        let mut done = false;
        let flush = 'pump: {
            if crate::conn::io::ingress::schedule::Status::new(h3).cancelled(None) {
                break 'pump Flush::Blocked;
            }
            for _ in 0..32 {
                if let Err(error) = h3.publish_encoder()
                    && !h3.queues.is_pressure(&error)
                {
                    return Err(error.into());
                }
                let completed = {
                    let feedback = h3.session.qpack_decoder;
                    let Some(write) = h3.queues.front(&mut h3.qpack.feedback, feedback) else {
                        break 'pump Flush::Drained;
                    };
                    let target = write.target();
                    let id = target.stream_id();
                    let mut table = self.scope.streams();
                    let outcome = if let Some(key) = target.key() {
                        let handle = table
                            .resident()
                            .bind(self.owner, Local::new(id, key))
                            .map_err(resident::Error::Stale)?;
                        table.try_write(handle, write)
                    } else {
                        let id = table
                            .view()
                            .resolve_send(id)
                            .map_err(resident::Error::Stream)?;
                        match table.send().try_admit(id, write) {
                            admit::Outcome::Admitted(admitted) => {
                                admit::Outcome::Admitted(admitted)
                            }
                            admit::Outcome::Discarded(discarded) => {
                                admit::Outcome::Discarded(discarded)
                            }
                            admit::Outcome::Blocked { owner } => admit::Outcome::Blocked { owner },
                            admit::Outcome::Failed { owner, error } => admit::Outcome::Failed {
                                owner,
                                error: resident::Error::Stream(error),
                            },
                        }
                    };
                    match outcome {
                        admit::Outcome::Admitted(admitted) => {
                            let done = admitted.get().completion();
                            let charge = if O::ENABLED {
                                admitted.get().retained()
                            } else {
                                Default::default()
                            };
                            let source = admitted.source();
                            owners::Projection::new(&mut *life, handle)
                                .admitted(charge, source.id());
                            admitted.commit();
                            done
                        }
                        admit::Outcome::Discarded(discarded) => {
                            let done = discarded.get().completion();
                            let charge = if O::ENABLED {
                                discarded.get().retained()
                            } else {
                                Default::default()
                            };
                            let source = discarded.source();
                            let cause = discarded.cause();
                            discarded.commit();
                            owners::Projection::new(&mut *life, handle).discarded(
                                charge,
                                source.id(),
                                cause,
                            );
                            done
                        }
                        admit::Outcome::Blocked { .. } => break 'pump Flush::Blocked,
                        admit::Outcome::Failed { error, .. } => return Err(error.into()),
                    }
                };
                match completed {
                    crate::conn::io::write::Completion::Queued => done = true,
                    crate::conn::io::write::Completion::Feedback => {
                        h3.events().resume()?;
                        if crate::conn::io::ingress::schedule::Status::new(h3).cancelled(None) {
                            break 'pump Flush::Blocked;
                        }
                    }
                }
            }
            if h3.queues.has_write(&h3.qpack.feedback) || h3.qpack.has_pending_encoder() {
                Flush::Pending
            } else {
                Flush::Drained
            }
        };
        if flush != Flush::Blocked
            || !crate::conn::io::ingress::schedule::Status::new(h3).cancelled(None)
        {
            let gate = match flush {
                Flush::Blocked => Gate::Held,
                Flush::Drained | Flush::Pending => Gate::Open,
            };
            h3.session.set_gate(gate)?;
        }
        Ok(report::Report::new(flush, done))
    }
}

impl<'d, 'a, 'scope, const ID: u8, B, const RECONCILE: bool> link::Recv<'d>
    for Transport<'d, 'a, 'scope, ID, B, RECONCILE>
where
    B: stream::Retain<'d>,
{
    type Credit = Credit<'scope>;
    type Error = manifold::Error;

    fn recv_stream(&mut self, id: Id) -> Result<Receive<'d, Self::Credit>, Self::Error> {
        let (held, fin) = {
            let mut table = self.scope.streams();
            if let Some(handle) = self.receive_handle.filter(|handle| handle.id() == id) {
                table.try_hold_eof(handle)?
            } else {
                let recv = table.view().resolve_recv(id)?;
                table.receive().hold_eof(recv)
            }
        };
        let Some(held) = held else {
            return Ok(if fin {
                Receive::Finished
            } else {
                Receive::Pending
            });
        };
        let (mut buffer, credit) = held.into_parts();
        let credit = Credit { id, inner: credit };
        let boundary = if fin { Boundary::End } else { Boundary::More };
        match stream::Retain::try_retain(&mut buffer) {
            Ok(bytes) => Ok(Receive::Segment {
                bytes,
                boundary,
                credit,
            }),
            Err(error) => {
                self.reject(credit);
                Err(manifold::Error::Retain(error))
            }
        }
    }

    fn accept(&mut self, credit: Self::Credit) -> Result<(), Self::Error> {
        let Credit { id, inner } = credit;
        let mut table = self.scope.streams();
        let mut recv = table.receive();
        self.credits.try_hold(id, inner, &mut recv)?;
        Ok(())
    }

    fn reject(&mut self, credit: Self::Credit) {
        let mut table = self.scope.streams();
        credit.inner.release(&mut table.receive());
    }

    fn release(&mut self, id: Id, bytes: NonZero<usize>) -> Result<(), Self::Error> {
        let credit = self.credits.try_take(id, bytes)?;
        let mut table = self.scope.streams();
        Ok(credit.release(&mut table.receive())?)
    }
}
