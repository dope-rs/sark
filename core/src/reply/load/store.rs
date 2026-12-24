use crate::reply;
use std::{cell, rc};

/// how much memory a cache or a shelf may take, and how much of it is taken
pub struct Store {
    pub most: usize,
    /// by keys and places
    pub size: usize,
    /// by texts, those too that have left it and are still on their way
    sum: rc::Rc<cell::Cell<usize>>,
}

impl Store {
    pub fn new(most: usize) -> Self {
        Self {
            most,
            size: 0,
            sum: rc::Rc::default(),
        }
    }

    pub fn is_free(&self, more: usize) -> bool {
        self.size + self.sum.get() + more <= self.most
    }

    /// a text that takes its place here, whether that is free or not
    pub fn shelve(&self, text: Vec<u8>) -> reply::Made {
        reply::Made::stored(text, &self.sum)
    }
}
