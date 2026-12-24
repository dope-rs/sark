use crate::{
    files::{self, sum, tree::due},
    reply,
};
use dope::native;
use dope_sys::file::watch;
use std::{collections, ops, rc};

/// a name with its place, here and in the kernel
const NOTE: usize = 1024;
/// names that one load may look at and leave where they are
const LOOKS: u32 = 64;

const _: () = assert!(3 * files::Facts::NEAR as usize <= files::Shelf::ROOM / 4);

type Map<K, T> = collections::HashMap<K, T, sum::Key>;

pub(super) enum Kept {
    Dir(watch::Dir),
    File(rc::Rc<files::Asset>),
}

struct Place {
    kept: Kept,
    weight: usize,
    /// it was found since the hand came by
    is_used: bool,
}

impl Place {
    /// is it on its way to somebody
    fn is_out(&self) -> bool {
        matches!(&self.kept, Kept::File(asset) if asset.is_out())
    }
}

/// every name with what stands under it, and who tells of those in a folder
pub(super) struct Names {
    pub(super) watch: Option<native::Watch>,
    /// names that are being opened
    pub(super) dues: due::Dues,
    places: Map<due::Name, Place>,
    /// the same names, those below a folder side by side
    order: collections::BTreeSet<due::Name>,
    /// the last name that was looked at for room
    hand: due::Name,
    /// by the numbers of the kernel, until these are given back
    dirs: Map<watch::Dir, due::Name>,
    /// what is on no shelf any more and has still to be let go
    pub(super) gone: Vec<Kept>,
    room: reply::Store,
}

impl Names {
    pub(super) fn new(most: usize) -> Self {
        Self {
            watch: None,
            dues: due::Dues::default(),
            places: Map::default(),
            order: collections::BTreeSet::new(),
            hand: due::Name::from(Vec::new()),
            dirs: Map::default(),
            gone: Vec::new(),
            room: reply::Store::new(most),
        }
    }

    /// the folder that a name stands in, none above the first one
    pub(super) fn above(path: &[u8]) -> Option<&[u8]> {
        match path.iter().rposition(|byte| *byte == b'/') {
            Some(at) => Some(&path[..at]),
            None if path.is_empty() => None,
            None => Some(b""),
        }
    }

    #[inline]
    pub(super) fn find(&mut self, path: &[u8]) -> Option<rc::Rc<files::Asset>> {
        let place = self.places.get_mut(path)?;
        let Kept::File(asset) = &place.kept else {
            return None;
        };
        place.is_used = true;
        Some(asset.clone())
    }

    pub(super) fn is_dir(&self, path: &[u8]) -> bool {
        let place = self.places.get(path);
        place.is_some_and(|place| matches!(place.kept, Kept::Dir(_)))
    }

    /// a name that is not at hand, in a folder that the kernel tells of
    pub(super) fn is_told(&self, path: &[u8]) -> bool {
        let is_told = Self::above(path).is_none_or(|home| self.is_dir(home));
        is_told && !self.places.contains_key(path)
    }

    pub(super) fn room(&mut self, size: usize) -> Option<reply::Made> {
        self.make(size);
        let text = || self.room.shelve(Vec::with_capacity(size));
        self.room.is_free(size).then(text)
    }

    /// what was being opened is at hand now, if there is room
    pub(super) fn fill(&mut self, path: &[u8], kept: Kept) {
        let weight = match &kept {
            Kept::Dir(_) => NOTE,
            Kept::File(asset) => NOTE + asset.weight(),
        };
        self.make(weight);
        let is_free = self.room.is_free(weight);
        let name = self.dues.borrow_mut().take(path);
        let Some(name) = name.filter(|_name| is_free) else {
            return self.gone.push(kept);
        };
        if let Kept::Dir(dir) = &kept {
            self.dirs.insert(*dir, name.clone());
        }
        self.room.size += weight;
        self.order.insert(name.clone());
        let place = Place {
            kept,
            weight,
            is_used: false,
        };
        self.places.insert(name, place);
    }

    /// a name goes, and with a folder all that lies below it
    pub(super) fn fall(&mut self, path: &[u8]) {
        if path.is_empty() {
            return self.clear();
        }
        let mut dues = self.dues.borrow_mut();
        dues.remove(path);
        let Some(place) = self.places.remove(path) else {
            return;
        };
        self.order.remove(path);
        self.room.size -= place.weight;
        if matches!(place.kept, Kept::Dir(_)) {
            let ends = [b'/', b'/' + 1];
            let [first, last] = ends.map(|end| due::Name::from([path, &[end]].concat()));
            let below = first..last;
            dues.extract_if(below.clone(), |_name| true).for_each(drop);
            for name in self.order.extract_if(below, |_name| true) {
                if let Some(place) = self.places.remove(&name) {
                    self.room.size -= place.weight;
                    self.gone.push(place.kept);
                }
            }
        }
        self.gone.push(place.kept);
    }

    /// one for all folders, and never closed: that would wait for the kernel
    pub(super) fn watch(&mut self) -> Result<&native::Watch, watch::Error> {
        if self.watch.is_none() {
            self.watch = Some(native::Watch::new()?);
        }
        self.watch.as_ref().ok_or(watch::Error::Platform)
    }

    /// the folder that has this number, if it has not fallen
    pub(super) fn home(&self, dir: watch::Dir) -> Option<&due::Name> {
        let name = self.dirs.get(&dir)?;
        let place = self.places.get(name)?;
        matches!(place.kept, Kept::Dir(now) if now == dir).then_some(name)
    }

    pub(super) fn clear(&mut self) {
        self.dues.borrow_mut().clear();
        let places = self.places.drain().map(|(_name, place)| place.kept);
        self.gone.extend(places);
        self.order.clear();
        self.dirs.clear();
        self.room.size = 0;
    }

    /// some of those that are gone, so that no pass stands still for all of them
    pub(super) fn part(&mut self, least: usize) {
        for _ in 0..least.max(self.gone.len() / 64) {
            let Some(kept) = self.gone.pop() else {
                break;
            };
            if let (Kept::Dir(dir), Some(watch)) = (kept, &self.watch)
                && self.home(dir).is_none()
            {
                watch.leave(dir);
                self.dirs.remove(&dir);
            }
        }
    }

    /// room for so much more: names that were not found since the hand came by go, if they are on their way to nobody
    fn make(&mut self, more: usize) {
        let mut looks = 0;
        while !self.room.is_free(more) && looks < LOOKS {
            let ahead = (ops::Bound::Unbounded, ops::Bound::Excluded(&*self.hand));
            let name = self.order.range::<[u8], _>(ahead).next_back();
            let Some(name) = name.or_else(|| self.order.last()).cloned() else {
                break;
            };
            use std::mem::take;
            let place = self.places.get_mut(&name);
            let is_used = place.is_some_and(|place| take(&mut place.is_used) || place.is_out());
            if is_used || self.is_home(&name) {
                looks += 1;
            } else {
                self.fall(&name);
                self.part(1);
            }
            self.hand = name;
        }
    }

    /// something lies below it, at hand or being opened
    fn is_home(&self, path: &[u8]) -> bool {
        if path.is_empty() {
            return true;
        }
        if !self.is_dir(path) {
            return false;
        }
        let first = [path, b"/"].concat();
        let below = (ops::Bound::Included(&*first), ops::Bound::Unbounded);
        let dues = self.dues.borrow();
        [&self.order, &*dues].into_iter().any(|names| {
            let name = names.range::<[u8], _>(below).next();
            name.is_some_and(|name| name.starts_with(&first))
        })
    }
}
