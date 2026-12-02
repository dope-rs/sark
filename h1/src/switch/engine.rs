//! Static switching policy implementations.

use core::convert::Infallible;

use crate::switch::{self, Phase};
use sark_core::duplex::{self, machine::Machine};

pub trait Engine<'d> {
    type Raw;
    type Staged;
    type Duplex: duplex::Session<'d>;
    const SCRATCH: usize;

    fn mode(&self) -> switch::Mode;
    fn try_stage(
        &mut self,
        next: switch::Transition<Self::Raw>,
    ) -> Result<Self::Staged, switch::Error<Self::Raw>>;
    fn raw(&self) -> Result<&Machine<'d, Self::Duplex>, switch::Mode<Infallible>>;
    fn raw_mut(&mut self) -> Result<&mut Machine<'d, Self::Duplex>, switch::Mode<Infallible>>;
    fn staged_mut(
        &mut self,
    ) -> Result<&mut Machine<'d, Self::Duplex>, switch::Mode<sark_http::h1::switch::Kind, Infallible>>;
    fn commit(&mut self) -> Option<&mut Machine<'d, Self::Duplex>>;
}

impl<'d> Engine<'d> for switch::Disabled {
    type Raw = Infallible;
    type Staged = Infallible;
    type Duplex = duplex::Never;
    const SCRATCH: usize = 0;

    fn mode(&self) -> switch::Mode {
        switch::Mode::Http
    }

    fn try_stage(
        &mut self,
        next: switch::Transition<Self::Raw>,
    ) -> Result<Self::Staged, switch::Error<Self::Raw>> {
        match next.duplex {}
    }

    fn raw(&self) -> Result<&Machine<'d, Self::Duplex>, switch::Mode<Infallible>> {
        Err(switch::Mode::Http)
    }

    fn raw_mut(&mut self) -> Result<&mut Machine<'d, Self::Duplex>, switch::Mode<Infallible>> {
        Err(switch::Mode::Http)
    }

    fn staged_mut(
        &mut self,
    ) -> Result<&mut Machine<'d, Self::Duplex>, switch::Mode<sark_http::h1::switch::Kind, Infallible>>
    {
        Err(switch::Mode::Http)
    }

    fn commit(&mut self) -> Option<&mut Machine<'d, Self::Duplex>> {
        None
    }
}

impl<'d, D: duplex::Session<'d>> Engine<'d> for switch::Enabled<Machine<'d, D>> {
    type Raw = Machine<'d, D>;
    type Staged = ();
    type Duplex = D;
    const SCRATCH: usize = 1;

    fn mode(&self) -> switch::Mode {
        self.mode()
    }

    fn try_stage(
        &mut self,
        next: switch::Transition<Self::Raw>,
    ) -> Result<Self::Staged, switch::Error<Self::Raw>> {
        self.try_stage(next)
    }

    fn raw(&self) -> Result<&Machine<'d, D>, switch::Mode<Infallible>> {
        self.raw()
    }

    fn raw_mut(&mut self) -> Result<&mut Machine<'d, D>, switch::Mode<Infallible>> {
        self.raw_mut()
    }

    fn staged_mut(
        &mut self,
    ) -> Result<&mut Machine<'d, D>, switch::Mode<sark_http::h1::switch::Kind, Infallible>> {
        self.staged_mut()
    }

    fn commit(&mut self) -> Option<&mut Machine<'d, D>> {
        self.commit()
    }
}

impl<D> switch::Enabled<D> {
    pub fn mode(&self) -> switch::Mode {
        match self.0 {
            None => switch::Mode::Http,
            Some((Phase::Switching, kind, _)) => switch::Mode::Switching(kind),
            Some((Phase::Raw, kind, _)) => switch::Mode::Raw(kind),
        }
    }

    pub fn try_stage(&mut self, next: switch::Transition<D>) -> Result<(), switch::Error<D>> {
        let mode = self.mode();
        if !matches!(mode, switch::Mode::Http) {
            return Err(switch::Error::new(mode, next));
        }
        self.0 = Some((Phase::Switching, next.kind, next.duplex));
        Ok(())
    }

    pub fn commit(&mut self) -> Option<&mut D> {
        let (phase @ Phase::Switching, _, raw) = self.0.as_mut()? else {
            return None;
        };
        *phase = Phase::Raw;
        Some(raw)
    }
}
