use dope_fiber::{ask, resource};
use dope_manifold::io::layer;
use std::{num, rc};

#[derive(Clone)]
pub(crate) struct Order {
    pub(crate) head: rc::Rc<client::Head>,
    pub(crate) text: &'static [u8],
}

impl client::Request for Order {
    fn write(&self, out: client::Out<'_>) -> Result<client::Whole<'_>, client::Wrong> {
        if self.text.is_empty() {
            use sark::Verb;
            return out.head(Verb::Get, "/time")?.end();
        }
        let lines = out.start(&self.head);
        lines.header("key", b"a\nb".as_slice())?.body(self.text)
    }

    fn limit(&self) -> u32 {
        2
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Signed(pub(crate) ask::Handle<client::Pool<Order>>);

impl From<ask::Handle<client::Pool<Order>>> for Signed {
    fn from(handle: ask::Handle<client::Pool<Order>>) -> Self {
        Self(handle)
    }
}

impl resource::Remote for Signed {
    type Config = client::Origin;
    type Error = client::Start;
    type Pool = client::Pool<Order>;
    type Link<'d, H, I, T: layer::Client> = client::Lane<'d, Order, H, I, T>;

    fn most(_: &Self::Config) -> Option<num::NonZeroU32> {
        None
    }

    fn open<T: layer::Client>(
        origin: &Self::Config,
    ) -> Result<resource::Address<Self::Pool, T>, Self::Error> {
        origin.open(None, None)
    }
}
