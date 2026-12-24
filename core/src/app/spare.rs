use crate::head;
use std::rc;

const COUNT: usize = 256;
/// what the texts of all of them may hold together
const ROOM: usize = 1 << 20;

/// places that were used before, for whoever needs one next
pub struct Spare<T> {
    places: Vec<rc::Rc<T>>,
    room: usize,
}

impl<T> Default for Spare<T> {
    fn default() -> Self {
        Self {
            places: Vec::new(),
            room: 0,
        }
    }
}

impl Spare<head::Kept> {
    #[inline(always)]
    pub(crate) fn take(&mut self) -> rc::Rc<head::Kept> {
        let kept = self.places.pop().unwrap_or_default();
        self.room -= kept.room();
        kept
    }

    /// a place for a body alone
    pub fn body(&mut self, most: usize) -> rc::Rc<head::Kept> {
        let mut kept = self.take();
        rc::Rc::make_mut(&mut kept).alone(most);
        kept
    }

    #[inline(always)]
    pub fn give(&mut self, mut kept: rc::Rc<head::Kept>) {
        let Some(own) = rc::Rc::get_mut(&mut kept) else {
            return;
        };
        let room = self.room + own.room();
        if room <= ROOM && self.places.len() < COUNT {
            self.room = room;
            self.places.push(kept);
        }
    }
}

impl Spare<crate::Link> {
    pub fn take(&mut self, link: crate::Link) -> rc::Rc<crate::Link> {
        if let Some(mut old) = self.places.pop()
            && let Some(place) = rc::Rc::get_mut(&mut old)
        {
            *place = link;
            return old;
        }
        rc::Rc::new(link)
    }

    pub fn give(&mut self, mut link: rc::Rc<crate::Link>) {
        if self.places.len() < COUNT && rc::Rc::get_mut(&mut link).is_some() {
            self.places.push(link);
        }
    }
}
