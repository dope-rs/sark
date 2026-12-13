use dope::core::driver::{
    route::Identity,
    schedule::ready::wake::{
        self,
        queue::{Error, Queue, Registration},
    },
};
use o3::depot::queue::{links, resident::Fixed};

use crate::exchange::net::waiters::Waiters;
use std::marker::PhantomData;

pub(crate) trait PoolTag<'d, ID: Identity>: Copy {
    type Origins;
    type Path;
    type Head;
    type Lanes;
    type Connections: AsRef<[Queue<'d, Fixed<1>>]>;

    fn head(self) -> links::raw::Head<Self::Head>;

    fn wake(self, waiters: &Waiters<'d, ID, Self>);

    fn register<'target>(
        self,
        queue: &'target Queue<'d, Self::Lanes>,
        entry: &mut Registration<'target, 'd, Self::Lanes>,
        wake: &wake::Address<'d>,
    ) -> Result<(), Error>;
}

impl<'d, ID: Identity, P> PoolTag<'d, ID> for PhantomData<P> {
    type Origins = ();
    type Path = P;
    type Head = ();
    type Lanes = Fixed<1>;
    type Connections = [Queue<'d, Fixed<1>>; 1];

    fn head(self) -> links::raw::Head<()> {
        ().into()
    }

    fn wake(self, waiters: &Waiters<'d, ID, Self>) {
        waiters.active.wake_one::<0>();
    }

    fn register<'target>(
        self,
        queue: &'target Queue<'d, Self::Lanes>,
        entry: &mut Registration<'target, 'd, Self::Lanes>,
        wake: &wake::Address<'d>,
    ) -> Result<(), Error> {
        entry.try_register::<0>(queue, wake).map_err(Into::into)
    }
}
