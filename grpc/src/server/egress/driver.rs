use dope::core::driver::schedule::clock;
use o3::{buffer::resident, depot::queue::pool};
use sark_core::{
    deadline::{self, Book},
    manifold::{client::event::Reset, schedule, server::Connection as _},
};
use sark_h2::{conn::{self, event}, server::app, stream::Key};

use crate::{
    message,
    server::{
        call::{self, Handler, chunks},
        calls, egress,
        runtime::{
            Connection, policy,
            run::Failure,
            state::{self, active},
        },
        service::timers,
    },
};

pub(in crate::server) struct Driver<'a, 'r, 'd, X, O, P, E>
where
    O: Copy + Eq + 'd,
    X: policy::Dispatch<'d, O, Target = active::Entry<'r>>,
    E: event::Evidence,
{
    pub(in crate::server) exec: &'a mut X,
    pub(in crate::server) owner: O,
    pub(in crate::server) report: &'a mut P,
    pub(in crate::server) connection: &'a mut Connection<'d, E>,
    pub(in crate::server) store: &'a mut egress::Store,
    pub(in crate::server) data: &'a mut chunks::Pool<resident::Shared<'d>, event::Permit>,
    pub(in crate::server) messages: &'a mut pool::Lanes<message::Frame<resident::Shared<'d>>>,
    pub(in crate::server) times: &'a mut <X::Timer as timers::Policy>::State<'r, 'd>,
    pub(in crate::server) deadlines: &'a mut Option<deadline::Exact<Key, clock::Deadline<'d>>>,
    pub(in crate::server) released: egress::Release,
}

impl<'r, 'd, X, O, P, E> Driver<'_, 'r, 'd, X, O, P, E>
where
    O: Copy + Eq + 'd,
    X: policy::Dispatch<'d, O, Target = active::Entry<'r>>,
    E: event::Evidence,
    P: app::Diagnostic<Failure, O>,
{
    fn remove(&mut self, stream: Key) -> Result<(), egress::Fault> {
        let released = self.store.remove(stream, self.connection)?;
        self.released.prepared |= released.prepared;
        self.released.output |= released.output;
        Ok(())
    }

    fn terminal(&mut self, stream: Key, error: egress::Error<conn::Error>) {
        match &error {
            egress::Error::Fault(
                egress::Fault::Lane(_) | egress::Fault::Accounting | egress::Fault::Credit(_),
            ) => self.connection.fail(),
            egress::Error::Write(_)
            | egress::Error::Fault(egress::Fault::Protocol | egress::Fault::Response(_)) => {
                self.connection.reset(stream, Reset::Internal)
            }
        }
        self.report.diagnostic(self.owner, Failure::from_output(stream, error));
    }

    fn retire(
        &mut self,
        record: &mut call::State<'r, Handler<X::Call, X::State>, resident::Shared<'d>>,
    ) -> Result<(), calls::Error> {
        let entry = record.entry;
        if let Some(book) = &mut *self.deadlines {
            book.cancel(entry.key());
        }
        <X::Timer as state::Timing<'d>>::cancel(self.times, entry);
        if let Some(call) = record.active() {
            self.exec.cancel(self.owner, entry, &mut call.handler);
        }
        calls::Store::<_, _, _, conn::DataBlock>::release(
            record, self.data, self.messages,
        )
    }
}

impl<'r, 'd, X, O, P, E>
    schedule::Driver<call::State<'r, Handler<X::Call, X::State>, resident::Shared<'d>>>
    for Driver<'_, 'r, 'd, X, O, P, E>
where
    O: Copy + Eq + 'd,
    X: policy::Dispatch<'d, O, Target = active::Entry<'r>>,
    E: event::Evidence,
    P: app::Diagnostic<Failure, O>,
{
    type Key = Key;
    type Block = conn::DataBlock;
    type Permit = ();

    fn permit(&mut self) -> Option<()> {
        Some(())
    }

    fn turn(
        &mut self,
        (): (),
        mut slot: schedule::Entry<
            '_, Key, call::State<'r, Handler<X::Call, X::State>, resident::Shared<'d>>,
        >,
        class: schedule::WorkClass,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        let stream = slot.key();
        let result = match class {
            schedule::WorkClass::Control => {
                self.store.control(stream, self.connection, &mut self.released.prepared)
            }
            schedule::WorkClass::Data => {
                self.store.data(stream, self.connection, &mut self.released.output)
            }
        };
        let pending = match result {
            Ok(step @ (schedule::DataTurn::Progress(_) | schedule::DataTurn::Blocked(_))) => {
                return schedule::ControlTurn::from_step(step, class).apply(slot);
            }
            Ok(schedule::DataTurn::Idle) => {
                match self.store.try_pending(stream) {
                    Ok(pending) if pending || !slot.get_mut().is_done() => {
                        return schedule::ControlTurn::from_step(
                            schedule::DataTurn::Idle, class,
                        ).apply(slot);
                    }
                    result => result.map(|_| ()),
                }
            }
            Ok(schedule::DataTurn::Complete) => {
                let result = self.remove(stream);
                if result.is_ok() && !slot.get_mut().is_done() {
                    return schedule::ControlTurn::from_step(
                        schedule::DataTurn::Idle, class,
                    ).apply(slot);
                }
                result
            }
            Err(error) => {
                let result = self.remove(stream);
                self.terminal(stream, error);
                result
            }
        };
        if let Err(fault) = pending {
            self.connection.fail();
            self.terminal(stream, fault.into());
            return schedule::ControlTurn::from_step(
                schedule::DataTurn::Idle, class,
            ).apply(slot);
        }
        match self.retire(slot.get_mut()) {
            Ok(()) => schedule::ControlTurn::from_step(
                schedule::DataTurn::Complete, class,
            ).apply(slot),
            Err(error) => {
                self.connection.fail();
                self.terminal(stream, egress::Fault::Response(error.status()).into());
                schedule::ControlTurn::from_step(
                    schedule::DataTurn::Idle, class,
                ).apply(slot)
            }
        }
    }
}
