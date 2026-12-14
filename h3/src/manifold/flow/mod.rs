use sark_core::http::field::metadata::{block, section::rules};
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
use resident::{Handle, Owner};
use sark_core::{life, manifold::stream::Boundary};

use crate::{
    conn::{
        Connection,
        io::{ingress::schedule, sealed, write::Gate},
    },
    link::{self, Flush, Receive},
    manifold::{self, credits},
};

pub struct Transport<'d, 'a, 'scope, const ID: u8, B: stream::Recv, const TRACKED: usize> {
    pub(super) scope: &'a mut scope::Access<'scope, 'd, ID, B, TRACKED>,
    pub(super) credits: &'a mut credits::Ledger,
    owner: Owner<'scope>,
    pub(super) receive_handle: Option<Handle<'scope>>,
}

pub struct Credit<'scope> {
    pub(super) id: Id,
    pub(super) inner: credit::Credit<'scope>,
}

impl<'d, 'a, 'scope, const ID: u8, B: stream::Recv, const TRACKED: usize>
    Transport<'d, 'a, 'scope, ID, B, TRACKED>
{
    pub(super) fn new(
        scope: &'a mut scope::Access<'scope, 'd, ID, B, TRACKED>,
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

    pub(super) fn pump<const SETTLE: bool, P, H, C, O>(
        &mut self,
        h3: &mut Connection<'d, P, rules::RejectPush, H>,
        life: &mut O,
        handle: C,
    ) -> Result<report::Report, manifold::Error>
    where
        P: rules::Policy,
        H: block::Initial,
        C: Copy,
        O: life::Mode<C, Id>,
        B: stream::Retain<'d>,
    {
        let mut report = report::Report::new(Flush::Drained, false);
        loop {
            let mut done = false;
            let flush = 'pump: {
                if schedule::Status::new(h3).has_cancel() {
                    return Ok(report.merged(report::Report::new(Flush::Blocked, done)));
                }
                for _ in 0..32 {
                    h3.publish()?;
                    if let Some(target) = h3.session.qpack_decoder
                        && let Some(feedback) = sealed::Feedback::new(
                            &mut h3.qpack.feedback,
                            &mut h3.queues.write_budget,
                        )
                    {
                        if !sealed::progressed(self.scope.sender().try_write_at(
                            self.owner,
                            target.stream_id(),
                            target.key(),
                            feedback,
                        ))? {
                            break 'pump Flush::Blocked;
                        }
                        h3.events().resume()?;
                        if schedule::Status::new(h3).has_cancel() {
                            return Ok(report.merged(report::Report::new(Flush::Blocked, done)));
                        }
                        continue;
                    }
                    let Some(write) = h3.queues.front() else {
                        break 'pump Flush::Drained;
                    };
                    if !write.submit(self.scope.sender(), self.owner, life, handle)? {
                        break 'pump Flush::Blocked;
                    }
                    done = true;
                }
                if h3.queues.has_write(&h3.qpack.feedback) || h3.qpack.is_pending() {
                    Flush::Pending
                } else {
                    Flush::Drained
                }
            };
            let gate = match flush {
                Flush::Blocked => Gate::Held,
                Flush::Drained | Flush::Pending => Gate::Open,
            };
            h3.session.set_gate(gate)?;
            report = report.merged(report::Report::new(flush, done));
            if !SETTLE || report.flush() != Flush::Pending {
                return Ok(report);
            }
        }
    }
}

impl<'scope> Credit<'scope> {
    pub(super) fn receive<'d, const ID: u8, B: stream::Retain<'d>, const TRACKED: usize>(
        scope: &mut scope::Access<'scope, 'd, ID, B, TRACKED>,
        handle: Option<Handle<'scope>>,
        id: Id,
    ) -> Result<Receive<'d, Self>, manifold::Error> {
        let (held, fin) = if let Some(handle) = handle {
            scope.receiver().try_hold_eof(handle)?
        } else {
            let recv = scope.registry().resolve_recv(id)?;
            scope.receiver().hold_eof(recv)
        };
        let Some(held) = held else {
            return Ok(if fin {
                Receive::Finished
            } else {
                Receive::Pending
            });
        };
        let (mut buffer, credit) = held.into_parts();
        let boundary = if fin { Boundary::End } else { Boundary::More };
        match stream::Retain::try_retain(&mut buffer) {
            Ok(bytes) => Ok(Receive::Segment {
                bytes,
                boundary,
                credit: Self { id, inner: credit },
            }),
            Err(error) => {
                credit.release(scope);
                Err(manifold::Error::Retain(error))
            }
        }
    }
}

impl<'d, 'scope, const ID: u8, B, const TRACKED: usize> link::Recv<'d>
    for Transport<'d, '_, 'scope, ID, B, TRACKED>
where
    B: stream::Retain<'d>,
{
    type Credit = Credit<'scope>;
    type Error = manifold::Error;

    fn recv_stream(&mut self, id: Id) -> Result<Receive<'d, Self::Credit>, Self::Error> {
        let handle = self.receive_handle.filter(|handle| handle.id() == id);
        match Credit::receive(self.scope, handle, id)? {
            Receive::Finished if self.credits.has_debt(id) => Ok(Receive::Covered),
            input => Ok(input),
        }
    }

    fn accept(
        &mut self,
        credit: Self::Credit,
    ) -> Result<impl link::Accepted<'d, Self::Credit, Self::Error> + '_, Self::Error> {
        let Credit { id, inner } = credit;
        Ok(self.credits.try_hold(
            id,
            inner,
            self.scope,
            self.receive_handle.filter(|handle| handle.id() == id),
        )?)
    }

    fn reject(&mut self, credit: Self::Credit) {
        credit.inner.release(self.scope);
    }

    fn release(&mut self, id: Id, bytes: NonZero<usize>) -> Result<(), Self::Error> {
        let credit = self.credits.try_take(id, bytes)?;
        Ok(credit.release(self.scope)?)
    }
}
