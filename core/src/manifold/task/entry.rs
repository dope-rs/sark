use crate::{
    manifold::task::{Body, Loan, StreamSlot},
    route::Reject,
};
use dope_core::driver::schedule::{
    app::step::Flow,
    ready::{self, node, node::owner},
};
use o3::mem::Return;

pub struct Future<Tag, F, Id> {
    pub tag: Tag,
    pub future: F,
    pub id: Id,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Task(node::Error),
    Owner(owner::Error),
    Exhausted,
}

impl Error {
    pub fn reject(self) -> Reject {
        match self {
            Self::Task(node::Error::Capacity { .. }) | Self::Exhausted => Reject::Unavailable,
            Self::Task(node::Error::ParentStale | node::Error::WakeHopCeiling { .. })
            | Self::Owner(owner::Error::Foreign { .. } | owner::Error::Stale { .. }) => {
                Reject::Internal
            }
        }
    }
}

pub trait Scope<'d>: Sized {
    type Value;
    type Target: Copy;
    type Task;
    type Record: Detached<Value = Self::Value, Target = Self::Target> + Return<Item = ()>;
    type Permit: Install<Self::Value, Self::Target, Self::Task, Self::Record>;
    type Entry<'a>: Attached<Value = Self::Value, Target = Self::Target>
    where
        Self: 'a;

    fn into_admit(
        self,
        owner: owner::Owner<Self::Target>,
        parent: ready::Target<'d>,
    ) -> Result<Self::Permit, Error>;

    fn entry(&mut self, task: &Self::Task) -> Option<Self::Entry<'_>>;
}

pub trait Install<F, T, K, R> {
    fn install(self, value: F, target: T) -> (K, R);
}

pub trait Ready<T> {
    fn flow(self, scope: owner::Scope<T>, force: bool) -> Flow;
}

pub trait Record<const D: bool = false>: Loan<D> {
    type Queue: Ready<Self::Target>;
    type Attached: Attached<Value = Self::Value, Target = Self::Target>;
    type Vacant: Vacant<Value = Self::Value, Record = Self>;

    fn owners(&self) -> Self::Queue;

    fn target(&mut self) -> &mut Self::Target;

    fn idle(self) -> Self::Attached;

    fn vacate(self) -> Self::Vacant;
}

pub trait Attached: Record<false, Attached = Self> {
    fn wake(self);

    fn notify(self, scope: owner::Scope<Self::Target>) -> Flow;
}

pub trait Detached: Record<true> {
    fn resume(self, requeue: bool) -> Self::Attached;
}

pub trait Vacant {
    type Value;
    type Record;

    fn insert(self, value: Self::Value) -> Self::Record;
}

pub struct Reuse<V, Tag>(pub V, pub Tag);

impl<V: Vacant, Tag, S> StreamSlot<S> for Reuse<V, Tag>
where
    V::Value: From<Body<Tag, S>>,
{
    type Owner = Option<V::Record>;

    fn insert(self, source: Option<S>) -> Self::Owner {
        Some(self.0.insert(V::Value::from(Body {
            tag: self.1,
            stream: source?,
        })))
    }
}
