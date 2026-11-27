use sark_core::manifold::{client::event::Reset, server::Connection as _};
use sark_h2::{conn, conn::event, server::app, stream::Key};

use crate::server::{
    egress,
    runtime::{Connection, run::Failure},
};

pub(in crate::server) struct Driver<'a, 'd, O, P, E>
where
    O: Copy + Eq + 'd,
    E: event::Evidence,
{
    pub(in crate::server) owner: O,
    pub(in crate::server) report: &'a mut P,
    pub(in crate::server) connection: &'a mut Connection<'d, E>,
    pub(in crate::server) store: &'a mut egress::Store,
    pub(in crate::server) released: egress::Release,
}

impl<'d, O, P, E> Driver<'_, 'd, O, P, E>
where
    O: Copy + Eq + 'd,
    E: event::Evidence,
    P: app::Diagnostic<Failure, O>,
{
    pub(in crate::server) unsafe fn remove(&mut self, stream: Key) -> Result<(), egress::Fault> {
        let released = unsafe { self.store.remove(stream, self.connection) }?;
        self.released.prepared |= released.prepared;
        self.released.output |= released.output;
        Ok(())
    }

    pub(in crate::server) fn terminal(&mut self, stream: Key, error: egress::Error<conn::Error>) {
        match &error {
            egress::Error::Fault(egress::Fault::Accounting | egress::Fault::Credit(_)) => {
                self.connection.fail()
            }
            egress::Error::Write(_)
            | egress::Error::Fault(egress::Fault::Protocol | egress::Fault::Response(_)) => {
                self.connection.reset(stream, Reset::Internal)
            }
        }
        self.report
            .diagnostic(self.owner, Failure::from_output(stream, error));
    }
}
