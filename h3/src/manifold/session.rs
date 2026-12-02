use dope::core::random;
use dope_quic::{
    conn::{
        scope,
        stream::resident::{Handle, Local},
    },
    stream::Recv,
};
use sark_http::{field::metadata::section::rules, payload::compress::dynamic::hash};

use crate::{
    conn::{Connection, io, options, options::plan},
    manifold::{Binding, Error, credits, flow},
};

pub struct Session<
    'd,
    P: rules::Policy = rules::RetainRaw,
    H: sark_http::field::metadata::block::Initial = sark_http::field::metadata::block::Response,
> {
    pub(in crate::manifold) h3: Connection<'d, P, rules::RejectPush, H>,
    pub(in crate::manifold) receive_credits: credits::Ledger,
}

impl<H: sark_http::field::metadata::block::Initial> Session<'_, rules::RetainRaw, H> {
    pub fn new() -> Result<Self, options::Error> {
        Self::with_config(options::Config::default())
    }

    pub fn with_config(config: options::Config) -> Result<Self, options::Error> {
        Self::from_plan(plan::Config::new(config)?)
    }
}

impl<'d, P: rules::Policy, H: sark_http::field::metadata::block::Initial> Session<'d, P, H> {
    pub fn from_plan(config: plan::Config) -> Result<Self, options::Error> {
        let seed = random::Seed::acquire().map_err(options::Error::Entropy)?;
        Self::from_seed(config, hash::Seed::new(&seed))
    }

    pub fn from_seed(config: plan::Config, seed: hash::Seed) -> Result<Self, options::Error> {
        let ready = config.ready_plan();
        Ok(Self {
            h3: config.build_seeded(seed)?,
            receive_credits: credits::Ledger::try_new(ready)?,
        })
    }
}

impl<'d, P: rules::Policy, H: sark_http::field::metadata::block::Initial> Session<'d, P, H> {
    pub(in crate::manifold) fn validate<const ID: u8, B>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B>,
    ) -> Result<(), Error>
    where
        B: Recv,
    {
        let current = quic.resident_origin();
        match self.h3.origin() {
            Some(found) => {
                if found == current {
                    Ok(())
                } else {
                    Err(Error::Origin {
                        expected: current,
                        found,
                    })
                }
            }
            None => self.h3.bind(current).map_err(Error::from),
        }
    }

    pub(in crate::manifold) fn bind_scope<'scope, const ID: u8, B>(
        &mut self,
        quic: &mut scope::Access<'scope, 'd, ID, B>,
    ) -> Result<Binding<'scope>, Error>
    where
        B: Recv,
    {
        let bound = self.h3.origin();

        match bound {
            Some(origin) => Ok(Binding::new(origin, quic.resident_owner(origin)?)),
            None => {
                let origin = quic.resident_origin();
                let owner = quic.resident_owner(origin)?;
                self.h3.bind(origin)?;
                Ok(Binding::new(origin, owner))
            }
        }
    }

    pub(in crate::manifold) fn bind<'scope, const ID: u8, B: Recv>(
        &mut self,
        quic: &mut scope::Access<'scope, 'd, ID, B>,
        local: Local,
    ) -> Result<Handle<'scope>, Error> {
        let owner = self.bind_scope(quic)?.owner();
        Ok(quic.bind_resident(owner, local)?)
    }

    pub fn h3(&self) -> &Connection<'d, P, rules::RejectPush, H> {
        &self.h3
    }

    pub(in crate::manifold) fn h3_mut(&mut self) -> &mut Connection<'d, P, rules::RejectPush, H> {
        &mut self.h3
    }

    pub fn send(&mut self) -> io::Send<'_, 'd, P, rules::RejectPush, H> {
        io::Send::new(&mut self.h3)
    }

    pub fn ingress(&mut self) -> flow::Ingress<'_, 'd, P, H> {
        flow::Ingress::new(self)
    }

    pub fn egress(&mut self) -> flow::Egress<'_, 'd, P, H> {
        flow::Egress::new(self)
    }
}
