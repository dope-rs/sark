use o3::buffer::resident;
use std::mem;

use dope::core::driver::Seed;
use dope::core::driver::route::{Identity, KeyTag};
use dope::core::driver::schedule::ready;
use dope::manifold::client::conn::open;
use dope::manifold::client::{close, conn};

use crate::client::{
    manifold::{
        conn::active::{Active, Admission},
        error,
        ops::cancels,
        ops::cancels::sealed::discard,
    },
    receive::assemble::Assembler,
    session,
    state::plan,
};

type Current<'a, 'd, ID> = (&'a conn::Id<'d, ID>, &'a mut Active<'d>);

pub(in crate::client::manifold) struct Phase<'d, ID: Identity> {
    resident: Option<(conn::Id<'d, ID>, Option<Active<'d>>)>,
    terminal: Option<error::Error>,
}

fn take(cause: &mut Option<error::Error>) -> Option<error::Error> {
    match cause {
        Some(error::Error::Exhausted(cause)) => Some(error::Error::Exhausted(*cause)),
        _ => cause.take(),
    }
}

const _: () = {
    type Id<'d> = conn::Id<'d, KeyTag<0>>;
    type Session<'d> = (Id<'d>, ready::Target<'d>, session::State<'d>);
    assert!(
        mem::size_of::<(Id<'_>, ready::Target<'_>)>()
            <= mem::size_of::<conn::Lifetime<'static, KeyTag<0>>>()
    );
    assert!(
        mem::size_of::<Phase<'static, KeyTag<0>>>()
            <= mem::size_of::<(Session<'_>, Option<error::Error>, u8)>()
    );
    assert!(
        mem::size_of::<Option<Phase<'static, KeyTag<0>>>>()
            == mem::size_of::<Phase<'static, KeyTag<0>>>()
    );
};

impl<'d, ID: Identity> Phase<'d, ID> {
    pub(super) const fn new() -> Self {
        Self {
            resident: None,
            terminal: None,
        }
    }

    pub(super) fn connect(
        &mut self,
        lifetime: conn::Lifetime<'d, ID>,
        ready: ready::Target<'d>,
        protocol: &plan::Plan,
        seed: &Seed,
        budget: resident::Budget<'d, ID::Path>,
    ) -> Result<(), close::Reason> {
        if matches!(self.resident, Some((_, Some(_)))) {
            return Err(close::Reason::Local(close::LocalOrigin::Superseded));
        }
        let (_, live) = self.resident.insert((lifetime.connection(), None));
        match Active::new(ready, protocol, seed, budget) {
            Ok(active) => {
                *live = Some(active);
                self.terminal = None;
                Ok(())
            }
            Err(error) => {
                self.terminal = Some(error::Error::Create(error));
                Err(close::Reason::Capacity(close::Capacity::Transport))
            }
        }
    }

    pub(in crate::client::manifold) fn open(&mut self) -> Option<Current<'_, 'd, ID>> {
        match &mut self.resident {
            Some((conn, Some(active))) if matches!(active.mode, Admission::Open) => {
                Some((conn, active))
            }
            _ => None,
        }
    }

    pub(in crate::client::manifold) fn owner_cap(&self) -> usize {
        match &self.resident {
            Some((_, Some(active))) if matches!(active.mode, Admission::Open) => active.owner_cap(),
            _ => 0,
        }
    }

    pub(in crate::client::manifold) fn unavailable(&mut self) -> error::Error {
        if matches!(&self.resident, Some((_, Some(active))) if matches!(active.mode, Admission::ReadingEof))
        {
            error::Error::Disconnected(close::Reason::Remote)
        } else {
            self.terminal().unwrap_or(error::Error::NotConnected)
        }
    }

    pub(in crate::client::manifold) fn terminal(&mut self) -> Option<error::Error> {
        take(&mut self.terminal)
    }

    pub(in crate::client::manifold) fn exhaust(&mut self, cause: open::Exhaustion) {
        if !matches!(self.resident, Some((_, Some(_)))) {
            self.terminal = Some(error::Error::Exhausted(cause));
        }
    }

    pub(in crate::client::manifold) fn disconnect(
        &mut self,
        conn: conn::Id<'d, ID>,
        reason: close::Reason,
        input: &mut Assembler<'d>,
        cancels: &cancels::Queue<'d, ID>,
    ) {
        let Some((current, live)) = &mut self.resident else {
            return;
        };
        if *current != conn {
            return;
        }
        let Some(active) = live else { return };
        if let Some(status) = input.disconnect(&mut active.session.calls)
            && self.terminal.is_none()
        {
            self.terminal = Some(error::Error::Protocol(status));
        }
        if !matches!(
            (&active.mode, reason, &self.terminal),
            (Admission::ReadingEof, close::Reason::Remote, None)
        ) {
            discard(cancels, conn, input);
            if let Some(error) = input.fault.take() {
                let fault = error.take().0;
                if self.terminal.is_none() {
                    self.terminal = Some(error::Error::Protocol(fault));
                }
            }
        }
        if self.terminal.is_none() {
            self.terminal = Some(error::Error::Disconnected(reason));
        }
        *live = None;
    }

    pub(in crate::client::manifold) fn fail(
        &mut self,
        conn: conn::Id<'d, ID>,
        failure: error::Error,
    ) {
        if let Some((current, Some(active))) = &mut self.resident
            && *current == conn
            && self.terminal.is_none()
        {
            active.mode = Admission::Retired;
            self.terminal = Some(failure);
        }
    }

    pub(in crate::client::manifold) fn signal(&self, conn: conn::Id<'d, ID>) {
        if let Some((current, Some(active))) = &self.resident
            && *current == conn
        {
            active.ready.wake();
        }
    }

    pub(in crate::client::manifold) fn get_mut(
        &mut self,
        conn: conn::Id<'d, ID>,
    ) -> Option<&mut Active<'d>> {
        match &mut self.resident {
            Some((current, live)) if *current == conn => live.as_mut(),
            _ => None,
        }
    }

    pub(in crate::client::manifold) fn parser(&mut self) -> Option<Current<'_, 'd, ID>> {
        match &mut self.resident {
            Some((conn, Some(active))) if !matches!(active.mode, Admission::Retired) => {
                Some((conn, active))
            }
            _ => None,
        }
    }

    pub(in crate::client::manifold) fn receiving(
        &mut self,
        conn: conn::Id<'d, ID>,
    ) -> Result<Option<Current<'_, 'd, ID>>, error::Error> {
        match &mut self.resident {
            Some((current, Some(active))) => match active.mode {
                Admission::Open | Admission::ReadingEof => Ok(Some((current, active))),
                Admission::Retired if *current == conn => {
                    Err(take(&mut self.terminal).unwrap_or(error::Error::NotConnected))
                }
                Admission::Retired => Ok(None),
            },
            _ => Ok(None),
        }
    }

    pub(in crate::client::manifold) fn missing(&mut self, conn: conn::Id<'d, ID>) -> error::Error {
        match self.resident {
            Some((retired, None)) if retired == conn => self.unavailable(),
            None => self.unavailable(),
            _ => error::Error::StaleCapability,
        }
    }

    pub(in crate::client::manifold) fn writing(
        &mut self,
        conn: conn::Id<'d, ID>,
    ) -> Result<&mut Active<'d>, error::Error> {
        match &mut self.resident {
            Some((current, _)) if *current != conn => Err(error::Error::StaleCapability),
            Some((_, Some(active))) => match active.mode {
                Admission::Open => Ok(active),
                Admission::ReadingEof => Err(error::Error::Disconnected(close::Reason::Remote)),
                Admission::Retired => {
                    Err(take(&mut self.terminal).unwrap_or(error::Error::NotConnected))
                }
            },
            _ => Err(take(&mut self.terminal).unwrap_or(error::Error::NotConnected)),
        }
    }

    pub(in crate::client::manifold) fn retire(
        &mut self,
        conn: conn::Id<'d, ID>,
        reason: close::Reason,
    ) {
        if let Some((current, Some(active))) = &mut self.resident
            && *current == conn
            && matches!(active.mode, Admission::Open)
        {
            if self.terminal.is_none() {
                if matches!(reason, close::Reason::Remote) {
                    active.mode = Admission::ReadingEof;
                    return;
                }
                self.terminal = Some(error::Error::Disconnected(reason));
            }
            active.mode = Admission::Retired;
        }
    }
}
