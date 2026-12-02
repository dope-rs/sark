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

pub struct Transport<'d, 'a, 'scope, const ID: u8, B: stream::Recv = Vec<u8>> {
    pub(super) scope: &'a mut scope::Access<'scope, 'd, ID, B>,
    credits: &'a mut credits::Ledger,
    owner: Owner<'scope>,
    receive_handle: Option<Handle<'scope>>,
}

pub struct Credit<'scope> {
    id: Id,
    inner: credit::Credit<'scope>,
}

impl<'d, 'a, 'scope, const ID: u8, B: stream::Recv> Transport<'d, 'a, 'scope, ID, B> {
    pub(super) fn new(
        scope: &'a mut scope::Access<'scope, 'd, ID, B>,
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

    fn pump<P, H, C, O>(
        &mut self,
        h3: &mut crate::conn::Connection<'d, P, rules::RejectPush, H>,
        life: &mut O,
        handle: C,
    ) -> Result<report::Report, manifold::Error>
    where
        P: rules::Policy,
        H: sark_http::field::metadata::block::Initial,
        C: Copy,
        O: life::Mode<C, Id>,
        B: stream::Retain<'d>,
    {
        if O::ENABLED {
            self.pump_as::<P, H, C, O>(h3, life, handle)
        } else {
            self.pump_as::<P, H, (), mode::Disabled>(h3, &mut mode::Disabled, ())
        }
    }

    fn pump_as<P, H, C, O>(
        &mut self,
        h3: &mut crate::conn::Connection<'d, P, rules::RejectPush, H>,
        life: &mut O,
        handle: C,
    ) -> Result<report::Report, manifold::Error>
    where
        P: rules::Policy,
        H: sark_http::field::metadata::block::Initial,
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
                if let Some(target) = h3.session.qpack_decoder
                    && !h3.qpack.feedback.is_empty()
                {
                    let bytes = h3.qpack.feedback.bytes();
                    let charge = crate::conn::output::WriteCharge::new(bytes.len(), 0);
                    match self.admit(target, bytes)? {
                        admit::Outcome::Admitted(admitted) => {
                            h3.queues.write_budget.release(
                                crate::conn::io::write::budget::WriteClass::Critical,
                                charge,
                            );
                            h3.qpack.feedback.clear();
                            admitted.commit();
                        }
                        admit::Outcome::Discarded(discarded) => {
                            h3.queues.write_budget.release(
                                crate::conn::io::write::budget::WriteClass::Critical,
                                charge,
                            );
                            h3.qpack.feedback.clear();
                            discarded.commit();
                        }
                        admit::Outcome::Blocked { .. } => break 'pump Flush::Blocked,
                        admit::Outcome::Failed { error, .. } => return Err(error.into()),
                    }
                    h3.events().resume()?;
                    if crate::conn::io::ingress::schedule::Status::new(h3).cancelled(None) {
                        break 'pump Flush::Blocked;
                    }
                    continue;
                }
                let Some(write) = h3.queues.front() else {
                    break 'pump Flush::Drained;
                };
                let target = write.target();
                let id = target.stream_id();
                match self.admit(target, write)? {
                    admit::Outcome::Admitted(admitted) => {
                        let charge = if O::ENABLED {
                            admitted.get().get().retained()
                        } else {
                            Default::default()
                        };
                        owners::Projection::new(&mut *life, handle).admitted(charge, id);
                        admitted.commit();
                    }
                    admit::Outcome::Discarded(discarded) => {
                        let charge = if O::ENABLED {
                            discarded.get().retained()
                        } else {
                            Default::default()
                        };
                        let cause = discarded.cause();
                        discarded.commit();
                        owners::Projection::new(&mut *life, handle).discarded(charge, id, cause);
                    }
                    admit::Outcome::Blocked { .. } => break 'pump Flush::Blocked,
                    admit::Outcome::Failed { error, .. } => return Err(error.into()),
                }
                done = true;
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

    fn admit<'loan, W: send::raw::Batch<'d>>(
        &'loan mut self,
        target: crate::stream::Target,
        source: W,
    ) -> Result<admit::Outcome<'loan, 'd, W, resident::Error, 1>, manifold::Error> {
        let id = target.stream_id();
        if let Some(key) = target.key() {
            let handle = self
                .scope
                .bind_resident(self.owner, Local::new(id, key))
                .map_err(resident::Error::Stale)?;
            return Ok(self.scope.try_write(handle, source));
        }
        let id = self
            .scope
            .resolve_send(id)
            .map_err(resident::Error::Stream)?;
        Ok(match self.scope.try_admit(id, source) {
            admit::Outcome::Admitted(admitted) => admit::Outcome::Admitted(admitted),
            admit::Outcome::Discarded(discarded) => admit::Outcome::Discarded(discarded),
            admit::Outcome::Blocked { owner } => admit::Outcome::Blocked { owner },
            admit::Outcome::Failed { owner, error } => admit::Outcome::Failed {
                owner,
                error: resident::Error::Stream(error),
            },
        })
    }
}

impl<'d, 'a, 'scope, const ID: u8, B> link::Recv<'d> for Transport<'d, 'a, 'scope, ID, B>
where
    B: stream::Retain<'d>,
{
    type Credit = Credit<'scope>;
    type Error = manifold::Error;

    fn recv_stream(&mut self, id: Id) -> Result<Receive<'d, Self::Credit>, Self::Error> {
        let (held, fin) =
            if let Some(handle) = self.receive_handle.filter(|handle| handle.id() == id) {
                self.scope.try_hold_eof(handle)?
            } else {
                let recv = self.scope.resolve_recv(id)?;
                self.scope.hold_eof(recv)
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
        self.credits.try_hold(id, inner, self.scope)?;
        Ok(())
    }

    fn reject(&mut self, credit: Self::Credit) {
        credit.inner.release(self.scope);
    }

    fn release(&mut self, id: Id, bytes: NonZero<usize>) -> Result<(), Self::Error> {
        let credit = self.credits.try_take(id, bytes)?;
        Ok(credit.release(self.scope)?)
    }
}
