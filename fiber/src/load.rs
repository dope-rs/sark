use crate::cache;
use dope_fiber::notify;
use std::{cell, collections, hash, rc};

/// one loads, the others wait for it
pub(crate) struct Load<T> {
    value: cell::OnceCell<sark::Result<T>>,
    over: notify::Notify,
    is_cut: cell::Cell<bool>,
    /// when it began, if nobody would say that its value has grown old
    begun: cell::Cell<Option<u64>>,
}

/// the key again, and the load that somebody leads
type Joined<K, T> = (cache::Key<K>, rc::Rc<Load<T>>);
type Same = hash::BuildHasherDefault<cache::Same>;
type Map<K, T> = collections::HashMap<cache::Key<K>, rc::Rc<Load<T>>, Same>;

pub(crate) struct Loads<K, T>(cell::RefCell<Map<K, T>>, cell::Cell<u64>);

pub(crate) struct Lead<'a, K: Eq, T> {
    pub(crate) key: cache::Key<K>,
    load: rc::Rc<Load<T>>,
    from: &'a Loads<K, T>,
}

impl<K, T> Default for Loads<K, T> {
    fn default() -> Self {
        Self(cell::RefCell::default(), cell::Cell::default())
    }
}

impl<K: Eq, T> Loads<K, T> {
    /// when he who asks for it came
    pub(crate) fn now(&self) -> u64 {
        self.1.get()
    }

    /// the lead of a load that nobody has begun, or whom to wait for
    pub(crate) fn join(&self, key: cache::Key<K>) -> Result<Lead<'_, K, T>, Joined<K, T>>
    where
        K: Clone,
    {
        use std::collections::hash_map::Entry;
        let mut loads = self.0.borrow_mut();
        let place = match loads.entry(key.clone()) {
            Entry::Occupied(load) => return Err((key, load.get().clone())),
            Entry::Vacant(place) => place,
        };
        let load = place.insert(rc::Rc::new(Load {
            value: cell::OnceCell::new(),
            over: notify::Notify::new(),
            is_cut: cell::Cell::new(false),
            begun: cell::Cell::new(None),
        }));
        let load = load.clone();
        Ok(Lead {
            key,
            load,
            from: self,
        })
    }

    pub(crate) fn cut(&self, key: &cache::Key<K>) {
        if let Some(load) = self.0.borrow_mut().remove(key) {
            load.is_cut.set(true);
        }
    }

    pub(crate) fn clear(&self) {
        for (_, load) in self.0.borrow_mut().drain() {
            load.is_cut.set(true);
        }
    }
}

impl<T: Clone> Load<T> {
    /// what it brings, if that is young enough for one who came then
    #[dope_fiber::fiber]
    pub(crate) async fn wait(&self, came: u64) -> Option<sark::Result<T>> {
        self.over.notified().await;
        let is_young = self.begun.get().is_none_or(|begun| came < begun);
        self.value.get().filter(|_value| is_young).cloned()
    }
}

impl<K: Eq, T> Lead<'_, K, T> {
    pub(crate) fn is_on(&self) -> bool {
        !self.load.is_cut.get()
    }

    /// whether every change made since is heard of
    pub(crate) fn is_told(&self) -> bool {
        self.load.begun.get().is_none()
    }

    /// it begins, and no change made from here on would be heard of
    pub(crate) fn begin(&self) {
        let now = self.from.1.get() + 1;
        self.from.1.set(now);
        self.load.begun.set(Some(now));
    }

    pub(crate) fn tell(self, value: sark::Result<T>) -> sark::Result<T>
    where
        T: Clone,
    {
        self.load.value.get_or_init(|| value).clone()
    }
}

impl<K: Eq, T> Drop for Lead<'_, K, T> {
    fn drop(&mut self) {
        if self.is_on() {
            self.from.cut(&self.key);
        }
        self.load.over.notify_waiters();
    }
}
