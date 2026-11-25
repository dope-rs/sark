use std::{mem, ops::ControlFlow};

use dope::manifold::network::wire;
use sark_core::manifold::{schedule, server::drain::Progress};

use crate::{
    conn::{self, event},
    server::{
        app,
        runtime::{Connection, input::{Fault, Turn}},
    },
};

pub(in crate::server) struct Read<'a, 'work, 'borrow, 'd, A, E, O, H, P>
where
    E: event::Evidence,
    A: app::Application<'d, E, O>,
{
    pub(in crate::server) app: &'a mut A,
    pub(in crate::server) state: &'a mut A::State,
    pub(in crate::server) connection: &'a mut Connection<'d, A, E>,
    pub(in crate::server) http: &'a mut H,
    pub(in crate::server) turn: app::Turn<'a, 'work, 'borrow, 'd, O>,
    pub(in crate::server) egress: schedule::Egress,
    pub(in crate::server) report: &'a mut P,
}

impl<'d, A, E, O, H, P> Read<'_, '_, '_, 'd, A, E, O, H, P>
where
    E: event::Evidence,
    A: app::Application<'d, E, O>,
    H: app::Exchange<'d, A, E, O>,
    P: app::Diagnostic<A::Failure, O>,
    Self: Drain<A::Failure>,
{
    pub(in crate::server) fn read<'w, W>(
        &mut self,
        source: &mut Turn<'_, 'w, 'd, W>,
    ) -> Result<Progress, app::Error<A::Failure>>
    where
        'd: 'w,
        W: wire::Spec,
    {
        if self.connection.status().is_closing() {
            source.discard();
            return Ok(Progress::default());
        }
        if let Err(error) = self.connection.ingress().try_bind(source.budget) {
            source.discard();
            return Err(error.into());
        }
        let result = if self.connection.ingress().has_event()
            || self.connection.ingress().is_blocked()
        {
            self.resume_inner::<W>()
        } else {
            Ok(Progress::default())
        };
        let result = match result {
            Ok(total) if total.is_exhausted() => return Ok(total),
            Ok(total) => self.drive(total, Some(&mut *source)),
            Err(error) => Err(error),
        };
        if let Err(error) = &result
            && (!error.connection().is_some_and(conn::Error::is_pressure)
                || !self.connection.ingress().is_blocked())
        {
            source.discard();
        }
        result
    }

    pub(in crate::server) fn resume<W: wire::Spec>(&mut self) -> Result<Progress, app::Error<A::Failure>> {
        if self.connection.status().is_closing() {
            return Ok(Progress::default());
        }
        self.resume_inner::<W>()
    }

    fn resume_inner<W: wire::Spec>(&mut self) -> Result<Progress, app::Error<A::Failure>> {
        let total = self.drain(false)?;
        if total.is_exhausted() || !self.connection.ingress().is_blocked() {
            return Ok(total);
        }
        self.drive::<W>(total, None)
    }

    fn drive<'w, W>(
        &mut self,
        mut total: Progress,
        mut source: Option<&mut Turn<'_, 'w, 'd, W>>,
    ) -> Result<Progress, app::Error<A::Failure>>
    where
        'd: 'w,
        W: wire::Spec,
    {
        loop {
            let result = match source.as_deref_mut() {
                Some(source) => match source.borrow(self.connection) {
                    ControlFlow::Continue(result) => result,
                    ControlFlow::Break(()) => return Ok(total),
                },
                None => self.connection.ingress().resume(),
            };
            let error = match result {
                Err(error) if error.is_pressure() => error,
                result => {
                    result?;
                    total.merge(self.drain(false)?);
                    return Ok(total);
                }
            };
            let drained = self.drain(true)?;
            total.merge(drained);
            if drained.is_exhausted() && self.connection.ingress().is_blocked() {
                return Ok(total);
            }
            if drained.is_exhausted() || !drained.has_drained() {
                return Err(error.into());
            }
        }
    }
}

pub(in crate::server) trait Drain<E> {
    fn drain(&mut self, retry: bool) -> Result<Progress, app::Error<E>>;
}

impl<'d, A, E, O, P> Drain<A::Failure> for Read<'_, '_, '_, 'd, A, E, O, (), P>
where
    E: event::Evidence,
    A: app::Application<'d, E, O>,
    P: app::Diagnostic<A::Failure, O>,
{
    fn drain(&mut self, _: bool) -> Result<Progress, app::Error<A::Failure>> {
        let _reserve = A::reserve(self.turn.work());
        self.app.drive(
            self.state, self.connection, &mut self.turn,
            mem::replace(&mut self.egress, schedule::Egress::Unchanged),
            self.http, self.report,
        )
    }
}
