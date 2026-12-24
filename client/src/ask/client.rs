use dope_fiber::{ask, resource};
use std::{num, rc};

#[derive(Clone, Copy)]
pub struct Client(pub(crate) ask::Handle<crate::Pool<rc::Rc<crate::Query>>>);

impl From<ask::Handle<crate::Pool<rc::Rc<crate::Query>>>> for Client {
    fn from(handle: ask::Handle<crate::Pool<rc::Rc<crate::Query>>>) -> Self {
        Self(handle)
    }
}

impl resource::Remote for Client {
    type Config = crate::Config;
    type Error = crate::Start;
    type Pool = crate::Pool<rc::Rc<crate::Query>>;
    type Link<'d, H, I> = crate::Lane<'d, rc::Rc<crate::Query>, H, I>;
    const EACH: num::NonZeroU32 = num::NonZeroU32::MIN.saturating_add(63);

    fn most(config: &crate::Config) -> Option<num::NonZeroU32> {
        config.max_connections
    }

    fn open(config: &crate::Config) -> Result<resource::Address<Self::Pool>, Self::Error> {
        let (mut own, peer) = config
            .origin
            .open(config.ca.as_deref(), config.tls.clone())?;
        own.idle = config.idle.into();
        Ok(resource::Address { peer, own })
    }
}

impl Client {
    pub fn request(self, verb: sark::Verb, path: &str) -> crate::Call {
        crate::Call::new(self, verb, path)
    }

    pub fn get(self, path: &str) -> crate::Call {
        self.request(sark::Verb::Get, path)
    }

    pub fn post(self, path: &str) -> crate::Call {
        self.request(sark::Verb::Post, path)
    }

    pub fn put(self, path: &str) -> crate::Call {
        self.request(sark::Verb::Put, path)
    }

    pub fn patch(self, path: &str) -> crate::Call {
        self.request(sark::Verb::Patch, path)
    }

    pub fn delete(self, path: &str) -> crate::Call {
        self.request(sark::Verb::Delete, path)
    }

    pub fn head(self, path: &str) -> crate::Call {
        self.request(sark::Verb::Head, path)
    }

    #[cold]
    pub(crate) fn origin(self, turn: &mut dope_fiber::Turn<'_>) -> Option<rc::Rc<crate::Origin>> {
        let own = self.0.own(turn)?;
        Some(own.origin.clone())
    }

    #[cold]
    pub(crate) fn error(
        self,
        turn: &mut dope_fiber::Turn<'_>,
        error: crate::Error,
    ) -> crate::Error {
        let origin = self.origin(turn);
        crate::Error { origin, ..error }
    }
}
