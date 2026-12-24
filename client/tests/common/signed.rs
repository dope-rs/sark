use dope_fiber::{ask, resource};
use std::{num, rc};

#[derive(Clone)]
pub(crate) struct Order {
    pub(crate) head: rc::Rc<sark_client::Head>,
    pub(crate) text: &'static [u8],
}

impl sark_client::Request for Order {
    fn write(
        &self,
        out: sark_client::Out<'_>,
    ) -> Result<sark_client::Whole<'_>, sark_client::Wrong> {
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
pub(crate) struct Signed(pub(crate) ask::Handle<sark_client::Pool<Order>>);

impl From<ask::Handle<sark_client::Pool<Order>>> for Signed {
    fn from(handle: ask::Handle<sark_client::Pool<Order>>) -> Self {
        Self(handle)
    }
}

impl resource::Remote for Signed {
    type Config = sark_client::Origin;
    type Error = sark_client::Start;
    type Pool = sark_client::Pool<Order>;
    type Link<'d, H, I> = sark_client::Lane<'d, Order, H, I>;

    fn most(_: &Self::Config) -> Option<num::NonZeroU32> {
        None
    }

    fn open(origin: &Self::Config) -> Result<resource::Address<Self::Pool>, Self::Error> {
        let (own, peer) = origin.open(None, None)?;
        Ok(resource::Address { peer, own })
    }
}
