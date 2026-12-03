//! Static switching policy implementations.

use core::convert::Infallible;

use crate::switch::{self, Phase};
use sark_core::duplex::{self, machine::Machine};
use sark_http::h1::switch::Kind;

pub trait Engine<'d> {
    type Raw;
    type Staged;
    type Live;
    const SCRATCH: usize;

    fn mode(&self) -> switch::Mode;
    fn try_stage(
        &mut self,
        next: switch::Transition<Self::Raw>,
    ) -> Result<Self::Staged, switch::Error<Self::Raw>>;
    fn raw(&self) -> Result<&Self::Live, switch::Mode<Infallible>>;
    fn raw_mut(&mut self) -> Result<&mut Self::Live, switch::Mode<Infallible>>;
    fn staged_mut(&mut self) -> Result<&mut Self::Live, switch::Mode<Kind, Infallible>>;
    fn commit(&mut self) -> Option<&mut Self::Live>;

    fn is_blocked<D: duplex::Session<'d>>(&self) -> bool
    where
        Self: Engine<'d, Live = Machine<'d, D>>,
    {
        use sark_core::duplex::machine;
        match self.raw() {
            Ok(raw) => {
                raw.hold() == machine::Hold::Held
                    || matches!(raw.access(), machine::Access::Blocked)
            }
            Err(switch::Mode::Http) => false,
            Err(switch::Mode::Switching(_)) => true,
        }
    }

    fn is_http(&self) -> bool {
        matches!(self.mode(), switch::Mode::Http)
    }
}

impl<'d> Engine<'d> for switch::Disabled {
    type Raw = Infallible;
    type Staged = Infallible;
    type Live = Machine<'d, duplex::Never>;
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

    fn raw(&self) -> Result<&Self::Live, switch::Mode<Infallible>> {
        Err(switch::Mode::Http)
    }

    fn raw_mut(&mut self) -> Result<&mut Self::Live, switch::Mode<Infallible>> {
        Err(switch::Mode::Http)
    }

    fn staged_mut(&mut self) -> Result<&mut Self::Live, switch::Mode<Kind, Infallible>> {
        Err(switch::Mode::Http)
    }

    fn commit(&mut self) -> Option<&mut Self::Live> {
        None
    }
}

impl<'d, D> Engine<'d> for switch::Enabled<D> {
    type Raw = D;
    type Staged = ();
    type Live = D;
    const SCRATCH: usize = 1;

    fn mode(&self) -> switch::Mode {
        match self.0 {
            None => switch::Mode::Http,
            Some((Phase::Switching, kind, _)) => switch::Mode::Switching(kind),
            Some((Phase::Raw, kind, _)) => switch::Mode::Raw(kind),
        }
    }

    fn try_stage(&mut self, next: switch::Transition<D>) -> Result<(), switch::Error<D>> {
        let mode = self.mode();
        if !matches!(mode, switch::Mode::Http) {
            return Err(switch::Error::new(mode, next));
        }
        self.0 = Some((Phase::Switching, next.kind, next.duplex));
        Ok(())
    }

    fn raw(&self) -> Result<&D, switch::Mode<Infallible>> {
        match &self.0 {
            Some((Phase::Raw, _, duplex)) => Ok(duplex),
            Some((Phase::Switching, kind, _)) => Err(switch::Mode::Switching(*kind)),
            None => Err(switch::Mode::Http),
        }
    }

    fn raw_mut(&mut self) -> Result<&mut D, switch::Mode<Infallible>> {
        match &mut self.0 {
            Some((Phase::Raw, _, duplex)) => Ok(duplex),
            Some((Phase::Switching, kind, _)) => Err(switch::Mode::Switching(*kind)),
            None => Err(switch::Mode::Http),
        }
    }

    /// Accesses staged raw state only for exact ingress attachment.
    #[doc(hidden)]
    fn staged_mut(&mut self) -> Result<&mut D, switch::Mode<Kind, Infallible>> {
        match &mut self.0 {
            Some((Phase::Switching, _, duplex)) => Ok(duplex),
            Some((Phase::Raw, kind, _)) => Err(switch::Mode::Raw(*kind)),
            None => Err(switch::Mode::Http),
        }
    }

    fn commit(&mut self) -> Option<&mut D> {
        let (phase @ Phase::Switching, _, raw) = self.0.as_mut()? else {
            return None;
        };
        *phase = Phase::Raw;
        Some(raw)
    }
}
