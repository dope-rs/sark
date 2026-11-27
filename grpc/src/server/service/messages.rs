//! Views and transferable ownership over one call's decoded message lane.

use std::{iter, mem};

use o3::{
    depot::{arena::linked, queue::pool},
};

use crate::{details, message};

pub struct Messages<'a, 'd> {
    lane: pool::Lane<'a, message::Frame<'d>>,
}

impl<'a, 'd> Messages<'a, 'd> {
    pub fn new(lane: pool::Lane<'a, message::Frame<'d>>) -> Self {
        Self { lane }
    }

    pub(in crate::server) fn into_frame(mut self) -> Result<message::Frame<'d>, crate::Status> {
        self.check_one()?;
        Ok(self
            .lane
            .pop_front()
            .ok_or(details::Buffered::Cardinality { actual: 0 })?)
    }

    pub fn try_one(self) -> Result<&'a message::Frame<'d>, crate::Status> {
        self.check_one()?;
        Ok(pool::View::from(self.lane)
            .front()
            .ok_or(details::Buffered::Cardinality { actual: 0 })?)
    }

    fn check_one(&self) -> Result<(), details::Buffered> {
        let actual = self.len();
        if actual != 1 {
            return Err(details::Buffered::Cardinality { actual });
        }
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.lane.count().get()
    }

    pub fn is_empty(&self) -> bool {
        self.lane.is_empty()
    }

    pub fn iter(&self) -> Iter<'_, 'd> {
        Iter::new(pool::View::from(&self.lane))
    }
}

impl<'a, 'd> IntoIterator for &'a Messages<'_, 'd> {
    type Item = &'a message::Frame<'d>;
    type IntoIter = Iter<'a, 'd>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'a, 'd> IntoIterator for Messages<'a, 'd> {
    type Item = &'a message::Frame<'d>;
    type IntoIter = Iter<'a, 'd>;

    fn into_iter(self) -> Self::IntoIter {
        Iter::new(pool::View::from(self.lane))
    }
}

pub struct Iter<'a, 'd> {
    cursor: linked::Iter<'a, message::Frame<'d>>,
    remaining: usize,
}

impl<'a, 'd> Iter<'a, 'd> {
    fn new(view: pool::View<'a, message::Frame<'d>>) -> Self {
        Self {
            cursor: view.iter(),
            remaining: view.len(),
        }
    }
}

impl<'a, 'd: 'a> Iterator for Iter<'a, 'd> {
    type Item = &'a message::Frame<'d>;

    fn next(&mut self) -> Option<Self::Item> {
        let message = self.cursor.next()?;
        self.remaining -= 1;
        Some(message)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, Some(self.remaining))
    }
}

impl iter::FusedIterator for Iter<'_, '_> {}

const _: () = {
    assert!(mem::size_of::<Messages<'_, '_>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Iter<'_, '_>>() == 3 * mem::size_of::<usize>());
};
