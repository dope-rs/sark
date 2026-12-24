use crate::ws::{self, both};
use std::{cell, rc};

/// what we say
pub struct Out(pub(super) rc::Rc<cell::RefCell<both::Both>>);

impl Out {
    /// one message, until the stream has taken it
    pub fn text<'a>(&'a mut self, text: &'a str) -> ws::Say<'a> {
        ws::Say {
            both: &self.0,
            text: Some(text),
        }
    }
}
