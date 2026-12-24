use crate::ws::{self, both};
use std::{cell, rc};

/// what the server says; its pings are answered here
pub struct Come(pub(super) rc::Rc<cell::RefCell<both::Both>>);

impl Come {
    /// the next message, `None` once the server has closed in good order; given up half-way it loses nothing
    pub fn text(&mut self) -> ws::Next<'_> {
        ws::Next(&self.0)
    }
}
