use dope::core::driver::{
    route::Identity,
    schedule::ready::wake::{
        self,
        queue::{Error, Queue, Registration},
    },
};
use o3::depot::queue::{links, resident::Fixed};

pub(crate) trait PoolTag<'d, ID: Identity>: Copy {
    type Origins;
    type Lanes;
    type Connections: AsRef<[Queue<'d, Fixed<1>>]>;

    fn head(self, origins: &Self::Origins) -> &links::raw::Chain;

    fn wake(self, queue: &Queue<'d, Self::Lanes>);

    fn register<'target>(
        self,
        queue: &'target Queue<'d, Self::Lanes>,
        entry: &mut Registration<'target, 'd, Self::Lanes>,
        wake: &wake::Waker<'d>,
    ) -> Result<(), Error>;
}

impl<'d, ID: Identity> PoolTag<'d, ID> for () {
    type Origins = links::raw::Chain;
    type Lanes = Fixed<1>;
    type Connections = [Queue<'d, Fixed<1>>; 1];

    fn head(self, origins: &Self::Origins) -> &links::raw::Chain {
        origins
    }

    fn wake(self, queue: &Queue<'d, Self::Lanes>) {
        queue.wake_one::<0>();
    }

    fn register<'target>(
        self,
        queue: &'target Queue<'d, Self::Lanes>,
        entry: &mut Registration<'target, 'd, Self::Lanes>,
        wake: &wake::Waker<'d>,
    ) -> Result<(), Error> {
        entry.try_register::<0>(queue, wake).map_err(Into::into)
    }
}
