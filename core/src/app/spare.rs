use crate::head;
use std::rc;

/// how many of a kind are kept
const COUNT: usize = 256;

/// places that were used before, for whoever needs one next
pub struct Spare<T> {
    places: Vec<rc::Rc<T>>,
    /// how much more memory may lie here with them
    room: usize,
}

impl<T> Spare<T> {
    /// `room`: how much memory all places may keep together
    pub const fn new(room: usize) -> Self {
        Self {
            places: Vec::new(),
            room,
        }
    }

    pub fn take(&mut self, value: T) -> rc::Rc<T> {
        if let Some(mut old) = self.places.pop()
            && let Some(place) = rc::Rc::get_mut(&mut old)
        {
            *place = value;
            return old;
        }
        rc::Rc::new(value)
    }

    /// one that nobody holds any more
    pub fn put(&mut self, mut place: rc::Rc<T>) {
        if self.places.len() < COUNT && rc::Rc::get_mut(&mut place).is_some() {
            self.places.push(place);
        }
    }
}

impl Spare<head::Kept> {
    /// what the places of one worker may keep, bought before its doors open
    pub const ROOM: usize = 1 << 20;

    /// the memory of the place that is taken next
    pub(crate) fn text(&mut self) -> Vec<u8> {
        let own = self.places.last_mut().and_then(rc::Rc::get_mut);
        let text = own.map(head::Kept::empty).unwrap_or_default();
        self.room += text.capacity();
        text
    }

    /// a place for a body alone
    pub fn body(&mut self, most: usize) -> rc::Rc<head::Kept> {
        if let Some(mut kept) = self.places.pop()
            && let Some(own) = rc::Rc::get_mut(&mut kept)
        {
            self.room += own.alone(most);
            return kept;
        }
        let mut kept = head::Kept::default();
        kept.alone(most);
        kept.into()
    }

    /// its loan goes home, its memory stays with it as far as there is room
    #[inline(always)]
    pub fn give(&mut self, mut kept: rc::Rc<head::Kept>) {
        let Some(own) = rc::Rc::get_mut(&mut kept) else {
            return;
        };
        let size = own.rest();
        if size <= self.room && self.places.len() < COUNT {
            self.room -= size;
            self.places.push(kept);
        }
    }
}
