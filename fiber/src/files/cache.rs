use std::{
    cell::{Cell, RefCell},
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
    mem::MaybeUninit,
    os::fd::AsFd as _,
};

use dope::{
    core::{
        Backend,
        dope_sys::io::file::native::Dir,
        driver::schedule::clock::Moment,
        io::{fs, transfer},
    },
    manifold::file::read,
};
use dope_fiber::{file::Operation, task::Fiber};
use o3::{
    alloc::Global,
    buffer::{resident, storage},
    depot::capacity::Full,
    depot::map::{
        self,
        keyed::{self, inline},
    },
    mem::Lease,
};
use sark_core::http::field::{Value, head::Qualities};

use crate::files::{Coding, Error};

pub(super) const CAPACITY: usize = 2 * 1024 * 1024;
pub(super) const SUPPORTED: bool = Backend::WATCH_CHANGES;
const MAX_BODY: usize = 128 * 1024;
const CELLS: usize = 256;

type Watch = <Backend as Dir>::Watch;
type Data<'d> = storage::Shared<resident::State<'d>>;
type Output<'d> = storage::Owned<resident::Budget<'d>>;
type Fill<'d> = read::Read<read::Release<Output<'d>>>;
type Entries<'d> = inline::Table<Entry<'d>, [Option<Entry<'d>>; CELLS]>;

pub(super) struct Cache<'d> {
    state: RefCell<State<'d>>,
    budget: resident::Budget<'d>,
    filling: Cell<bool>,
}

pub(super) struct Filling<'a, 'd>(&'a Cache<'d>);

impl Drop for Filling<'_, '_> {
    fn drop(&mut self) {
        self.0.filling.set(false);
    }
}

struct State<'d> {
    watch: Option<Watch>,
    entries: Entries<'d>,
    generation: u64,
    drained: Option<Moment<'d>>,
}

struct Invalidated;

struct Entry<'d> {
    hash: u64,
    name: storage::Shared,
    encoding: Option<Qualities>,
    asset: Asset<'d>,
}

struct Body<'d> {
    name: storage::Shared,
    asset: Asset<'d>,
}

#[derive(Clone, Copy)]
struct Name<'a> {
    hash: u64,
    bytes: &'a [u8],
}

#[derive(Clone, Copy)]
struct Variant<'a> {
    name: Name<'a>,
    encoding: Option<Qualities>,
}

pub(super) struct Asset<'d> {
    pub(super) data: Data<'d>,
    pub(super) length: fs::Len,
    pub(super) mime: Value<&'d [u8]>,
    pub(super) coding: Coding,
}

#[derive(Clone, Copy)]
pub(super) struct Miss<'a> {
    key: Variant<'a>,
    generation: u64,
}

pub(super) enum Lookup<'a, 'd> {
    Hit(Asset<'d>),
    Miss(Miss<'a>),
    Unavailable,
}

fn hash(bytes: &[u8]) -> u64 {
    let mut hasher = DefaultHasher::new();
    bytes.hash(&mut hasher);
    hasher.finish()
}

impl keyed::Cell for Entry<'_> {
    fn home(&self) -> u64 {
        self.hash
    }
}

impl<'d> keyed::Probe<Entry<'d>> for Name<'_> {
    fn hash(self) -> u64 {
        self.hash
    }

    fn same<'e>(self, item: &'e Entry<'d>) -> Option<&'e Entry<'d>> {
        (item.hash == self.hash && item.name.as_ref() == self.bytes).then_some(item)
    }
}

impl<'d> keyed::Probe<Entry<'d>> for Variant<'_> {
    fn hash(self) -> u64 {
        self.name.hash
    }

    fn same<'e>(self, item: &'e Entry<'d>) -> Option<&'e Entry<'d>> {
        (item.encoding == self.encoding)
            .then_some(item)
            .and_then(|item| self.name.same(item))
    }
}

impl<'d> keyed::Key<Entry<'d>> for Variant<'_> {
    type Rest = Body<'d>;

    fn make(self, rest: Body<'d>) -> Entry<'d> {
        Entry {
            hash: self.name.hash,
            name: rest.name,
            encoding: self.encoding,
            asset: rest.asset,
        }
    }
}

impl<'d> Cache<'d> {
    pub(super) fn try_new(
        dir: &fs::Dir,
        budget: Option<resident::Budget<'d>>,
    ) -> Option<Box<Self>> {
        let budget = budget?;
        let watch = Backend::watch_dir(dir.as_fd()).ok()?;
        watch.as_ref()?;
        Global
            .try_box(Self {
                state: RefCell::new(State {
                    watch,
                    entries: Entries::new(),
                    generation: 0,
                    drained: None,
                }),
                budget,
                filling: Cell::new(false),
            })
            .ok()
    }

    pub(super) fn find<'a>(
        &self,
        name: &'a [u8],
        encoding: Option<Qualities>,
        now: Moment<'d>,
    ) -> Lookup<'a, 'd> {
        let state = &mut *self.state.borrow_mut();
        let Some(watch) = &state.watch else {
            return Lookup::Unavailable;
        };
        if !state.entries.is_empty() && state.drained != Some(now) {
            if State::drain(watch, &mut state.entries, &mut state.generation).is_err() {
                state.watch = None;
                state.entries.clear();
                return Lookup::Unavailable;
            }
            state.drained = Some(now);
        }
        let key = Variant {
            name: Name {
                hash: hash(name),
                bytes: name,
            },
            encoding,
        };
        if let Some(entry) = state.entries.get(key)
            && let Ok(data) = entry.asset.data.try_clone()
        {
            return Lookup::Hit(Asset {
                data,
                ..entry.asset
            });
        }
        Lookup::Miss(Miss {
            key,
            generation: state.generation,
        })
    }

    pub(super) fn prepare(
        &self,
        file: fs::File,
        length: fs::Len,
    ) -> Result<(Fill<'d>, Filling<'_, 'd>), fs::File> {
        let Ok(bytes) = usize::try_from(fs::Offset::from(length).get()) else {
            return Err(file);
        };
        if bytes > MAX_BODY || self.filling.get() {
            return Err(file);
        }
        let capacity = bytes + 1;
        if self
            .budget
            .capacity()
            .saturating_sub(self.budget.resident())
            < capacity
        {
            self.state.borrow_mut().entries.clear();
        }
        let Ok(output) = storage::Owned::try_allocate(self.budget, capacity) else {
            return Err(file);
        };
        let output = Lease::open(read::Release::default(), output);
        match read::Read::try_new(file, output, fs::Offset::fixed::<0>()) {
            Ok(request) => {
                self.filling.set(true);
                Ok((request, Filling(self)))
            }
            Err(rejected) => Err(rejected.into_parts().0.0),
        }
    }
}

impl<'d> Filling<'_, 'd> {
    pub(super) fn publish(self, miss: Miss<'_>, asset: &Asset<'d>) {
        let state = &mut *self.0.state.borrow_mut();
        if state.watch.is_none() || state.generation != miss.generation {
            return;
        }
        let vacant = loop {
            match state.entries.entry(miss.key) {
                Ok(map::Entry::Vacant(vacant)) => break vacant,
                Ok(map::Entry::Occupied(_)) => return,
                Err(Full) => state.entries.clear(),
            }
        };
        let Ok(name) = storage::Shared::try_copy(vacant.key().name.bytes) else {
            return;
        };
        let Ok(data) = asset.data.try_clone() else {
            return;
        };
        vacant.insert(Body {
            name,
            asset: Asset { data, ..*asset },
        });
    }
}

impl<'d> State<'d> {
    fn drain(watch: &Watch, entries: &mut Entries<'d>, epoch: &mut u64) -> Result<(), Invalidated> {
        let mut buffer = [MaybeUninit::uninit(); 4096];
        for _ in 0..4 {
            match Backend::read_changes(watch, &mut buffer) {
                Ok(events) => {
                    *epoch = epoch.checked_add(1).ok_or(Invalidated)?;
                    for name in events {
                        let name = name
                            .and_then(|name| {
                                name.iter()
                                    .position(|&byte| byte == 0)
                                    .map(|end| &name[..end])
                            })
                            .ok_or(Invalidated)?;
                        Self::remove(entries, name);
                        if let Some(base) = name
                            .strip_suffix(b".br")
                            .or_else(|| name.strip_suffix(b".gz"))
                        {
                            Self::remove(entries, base);
                        }
                    }
                }
                Err(error) if error.is_block() => return Ok(()),
                Err(error) if error.is_intr() => continue,
                Err(_) => return Err(Invalidated),
            }
        }
        Err(Invalidated)
    }

    fn remove(entries: &mut Entries<'d>, name: &[u8]) {
        let name = Name {
            hash: hash(name),
            bytes: name,
        };
        while let Some(held) = entries.occupied(name) {
            held.clear();
        }
    }
}

pub(super) fn read<'p, 'd>(
    port: &'p read::Port<'d>,
    mut request: Fill<'d>,
    length: fs::Len,
) -> impl Fiber<'d, Output = Result<Data<'d>, Error>> + use<'p, 'd> {
    crate::fiber! { 'd => async move {
        let end = fs::Offset::from(length);
        if end.get() == 0 {
            return Ok(Data::new());
        }
        loop {
            let (read, result) = Operation::new(port, request)
                .await.map_err(|error| Error::Admission(error.into_parts().1))?;
            let amount: transfer::Len = result.map_err(Error::Read)?;
            let next = read.offset().checked_add(amount).map_err(Error::Offset)?;
            if next == end {
                return Ok(Data::from(read.into_parts().1.into_parts().1));
            }
            if amount.is_zero() {
                return Err(Error::Truncated { expected: end, observed: next });
            }
            request = read
                .try_append(next)
                .map_err(|_full| Error::Changed { expected: end, observed: next })?;
        }
    } }
}
