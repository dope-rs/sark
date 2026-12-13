use dope::core::driver::schedule::{
    app::step::Flow,
    ready::{self, node::owner},
};
use dope_fiber::task::storage::{
    self,
    fixed::{
        Admit, Id, Slab,
        schedule::{Pool, entry, queue, queue::Wake, ready::owned::Queue},
    },
};
use o3::{
    base::num::Epoch,
    depot::arena::slab::{self, Heap, external},
    mem::Return,
};
use sark_core::manifold::task::{
    Available, Body, Loan, Quota, StreamSlot,
    entry::{Attached, Detached, Error, Install, Ready, Record, Scope, Vacant},
    exec,
};
use sark_h1::{http::codec::canned, session::serve::Reserve, wire::parsing::Reason};
use std::pin::Pin;

#[must_use]
#[repr(transparent)]
pub struct Slot<T>(pub T);

type Permit<'a, 's, 'd, 'q, F, D, Tag, const Q: usize> =
    Slot<(Admit<'a, 's, 'd, F, D, Heap>, Tag, Available<'q, Q>)>;

impl<'a, 's, 'd, 'q, F, D, Tag, const N: usize, const Q: usize> Reserve<'d, 'q, Q>
    for Slot<(
        &'a mut storage::Scope<'s, Pin<&mut Slab<'d, F, N, D, Heap>>>,
        Tag,
    )>
{
    type Permit = Permit<'a, 's, 'd, 'q, F, D, Tag, Q>;
    type Error = Reason<'d>;

    fn reserve(self, quota: [&'q mut u32; Q]) -> Result<Self::Permit, Self::Error> {
        let (pool, tag) = self.0;
        let busy = Reason::capacity(canned::SERVICE_UNAVAILABLE);
        let quota = Quota::available(quota).ok_or(busy)?;
        Ok(Slot((pool.admit().ok_or(busy)?, tag, quota)))
    }
}

impl<'s, 'd, F, D, const Q: usize> exec::Install for Permit<'_, 's, 'd, '_, F, D, (), Q> {
    type Task = F;
    type Key = Id<'s, 'd, D>;

    fn insert(self, value: F) -> Self::Key {
        let (place, (), quota) = self.0;
        let (key, _) = place.insert(value);
        quota.charge();
        key
    }
}

impl<'a, 's, 'd, F, D, Tag, S, const Q: usize> StreamSlot<S>
    for Permit<'a, 's, 'd, '_, F, D, Tag, Q>
where
    F: From<Body<Tag, S>>,
{
    type Owner = Option<((Id<'s, 'd, D>,), slab::raw::Anchored<'a, F, D>)>;

    fn insert(self, source: Option<S>) -> Self::Owner {
        let (place, tag, quota) = self.0;
        let (key, member) = place.insert(F::from(Body {
            tag,
            stream: source?,
        }));
        quota.charge();
        Some(((key,), member))
    }
}

impl<'s, 'd, F, D, const N: usize> exec::Lookup<F, D>
    for Slot<storage::Scope<'s, Pin<&mut Slab<'d, F, N, D, Heap>>>>
{
    type Key = Id<'s, 'd, D>;

    fn entry(&mut self, key: &Self::Key) -> Option<slab::raw::Anchored<'_, F, D>> {
        self.0.entry(key)
    }
}

type Key<'s, 'd, D> = Id<'s, 'd, D, external::Key<Epoch>>;
type Item<'a, 'd, F, T, const D: bool = false> = Slot<entry::Record<'a, 'd, F, T, T, D>>;

impl<T> From<Slot<queue::Error<T>>> for Error {
    fn from(Slot(error): Slot<queue::Error<T>>) -> Self {
        match error {
            queue::Error::Task(error) => Self::Task(error),
            queue::Error::IdentityExhausted => Self::Exhausted,
            queue::Error::Owner(error) => Self::Owner(match error {
                queue::OwnerError::Foreign { owner } => owner::Error::Foreign {
                    lane: owner.lane(),
                    generation: owner.generation(),
                },
                queue::OwnerError::Stale { owner, current } => owner::Error::Stale {
                    lane: owner.lane(),
                    generation: owner.generation(),
                    current,
                },
            }),
        }
    }
}

impl<'a, 's, 'd, F, D, T: Copy> Scope<'d>
    for Slot<storage::Scope<'s, Pin<&'a mut Pool<'d, F, D, T>>>>
{
    type Value = F;
    type Target = T;
    type Task = Key<'s, 'd, D>;
    type Record = Item<'a, 'd, F, T, true>;
    type Permit = Slot<entry::Admission<'a, 's, 'd, F, D, T, T>>;
    type Entry<'b>
        = Item<'b, 'd, F, T>
    where
        Self: 'b;

    fn into_admit(
        self,
        owner: owner::Owner<T>,
        parent: ready::Target<'d>,
    ) -> Result<Self::Permit, Error> {
        let place = self.0.into_admit(owner, parent.into()).map_err(Slot)?;
        Ok(Slot(place))
    }

    fn entry(&mut self, task: &Self::Task) -> Option<Self::Entry<'_>> {
        self.0.entry(task).map(Slot)
    }
}

impl<'a, 's, 'd, F, D, T: Copy + 'a> Install<F, T, Key<'s, 'd, D>, Item<'a, 'd, F, T, true>>
    for Slot<entry::Admission<'a, 's, 'd, F, D, T, T>>
{
    fn install(self, value: F, target: T) -> (Key<'s, 'd, D>, Item<'a, 'd, F, T, true>) {
        let (key, record) = self.0.install::<()>(value, target);
        (key, Slot(record))
    }
}

impl<F, T: Copy, const D: bool> Loan<D> for Item<'_, '_, F, T, D> {
    type Value = F;
    type Target = T;

    fn value(&mut self) -> Pin<&mut F> {
        self.0.value()
    }

    fn discard(self) -> T {
        self.0.discard()
    }
}

impl<'a, 'd, F, T: Copy, const D: bool> Record<D> for Item<'a, 'd, F, T, D> {
    type Queue = Slot<Queue<'a, 'd, T>>;
    type Attached = Item<'a, 'd, F, T>;
    type Vacant = Slot<entry::Vacant<'a, 'd, F, T, T, D>>;

    fn owners(&self) -> Self::Queue {
        Slot(self.0.owners())
    }

    fn target(&mut self) -> &mut T {
        self.0.target()
    }

    fn idle(self) -> Self::Attached {
        Slot(self.0.idle())
    }

    fn vacate(self) -> Self::Vacant {
        Slot(self.0.vacate())
    }
}

impl<F, T: Copy> Attached for Item<'_, '_, F, T> {
    fn wake(self) {
        self.0.wake();
    }

    fn notify(self, scope: owner::Scope<T>) -> Flow {
        flow(self.0.try_wake(scope))
    }
}

impl<F, T: Copy> Detached for Item<'_, '_, F, T, true> {
    fn resume(self, requeue: bool) -> Self::Attached {
        Slot(if requeue {
            self.0.enqueue()
        } else {
            self.0.idle()
        })
    }
}

impl<F, T: Copy> Return for Item<'_, '_, F, T, true> {
    type Item = ();

    fn return_item(self, (): ()) {
        self.0.return_item(());
    }
}

fn flow(wake: Wake) -> Flow {
    match wake {
        Wake::Idle => Flow::Yield,
        Wake::Ready | Wake::Pending => Flow::Batch,
    }
}

impl<T> Ready<T> for Slot<Queue<'_, '_, T>> {
    fn flow(self, scope: owner::Scope<T>, force: bool) -> Flow {
        if force {
            Flow::Batch
        } else {
            flow(self.0.readiness(scope))
        }
    }
}

impl<'a, 'd, F, T: Copy, const D: bool> Vacant for Slot<entry::Vacant<'a, 'd, F, T, T, D>> {
    type Value = F;
    type Record = Item<'a, 'd, F, T, D>;

    fn insert(self, value: F) -> Self::Record {
        Slot(self.0.insert::<()>(value))
    }
}
