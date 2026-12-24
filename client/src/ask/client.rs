use dope_fiber::{ask, resource};
use dope_manifold::io::layer;
use std::{num, rc};

type Pool<W> = crate::Pool<rc::Rc<crate::Query<W>>, W>;

/// asks one origin: over HTTP/1.1, or over HTTP/2 as `Client<H2>`
#[derive(Clone, Copy)]
pub struct Client<W: crate::Wire = crate::H1>(pub(crate) ask::Handle<Pool<W>>);

impl<W: crate::Wire> From<ask::Handle<Pool<W>>> for Client<W> {
    fn from(handle: ask::Handle<Pool<W>>) -> Self {
        Self(handle)
    }
}

impl<W: crate::Wire> resource::Remote for Client<W> {
    type Config = crate::Config;
    type Error = crate::Start;
    type Pool = Pool<W>;
    type Link<'d, H, I, T: layer::Client> = W::Lane<'d, rc::Rc<crate::Query<W>>, H, I, T>;
    const EACH: num::NonZeroU32 = W::EACH;

    fn most(config: &crate::Config) -> Option<num::NonZeroU32> {
        config.max_connections
    }

    fn open<T: layer::Client>(
        config: &crate::Config,
    ) -> Result<resource::Address<Self::Pool, T>, Self::Error> {
        let identity = config.identity.as_ref();
        let identity = identity.map(|(cert, key)| (&**cert, &**key));
        let ca = config.ca.as_deref();
        let mut to = config.origin.meet::<W, Self::Pool, T>(ca, identity)?;
        to.own.idle = config.idle.into();
        Ok(to)
    }
}

impl<W: crate::Wire> Client<W> {
    pub fn request(self, verb: sark::Verb, path: &str) -> crate::Call<W> {
        crate::Call::new(self, verb, path)
    }

    pub fn get(self, path: &str) -> crate::Call<W> {
        self.request(sark::Verb::Get, path)
    }

    pub fn post(self, path: &str) -> crate::Call<W> {
        self.request(sark::Verb::Post, path)
    }

    pub fn put(self, path: &str) -> crate::Call<W> {
        self.request(sark::Verb::Put, path)
    }

    pub fn patch(self, path: &str) -> crate::Call<W> {
        self.request(sark::Verb::Patch, path)
    }

    pub fn delete(self, path: &str) -> crate::Call<W> {
        self.request(sark::Verb::Delete, path)
    }

    pub fn head(self, path: &str) -> crate::Call<W> {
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
