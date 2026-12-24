use sark::reply;
use std::{cell, rc};

#[derive(Clone)]
pub struct Query<W: crate::Wire = crate::H1> {
    pub(crate) head: W::Head,
    pub(crate) body: Option<reply::Load>,
    pub(crate) limit: u32,
    pub(crate) gzip: bool,
    /// it may be asked again also when it may have arrived
    pub(crate) is_free: bool,
    pub(crate) sent: cell::Cell<Option<bool>>,
}

impl<W: crate::Wire> Query<W> {
    pub(crate) fn new(verb: sark::Verb, path: &str) -> Result<Self, crate::Wrong> {
        use crate::Spell as _;
        use dope_manifold::desk::REPLY;
        Ok(Self {
            head: W::Head::new(verb, path)?,
            body: None,
            limit: REPLY,
            gzip: true,
            is_free: verb.is_idempotent(),
            sent: cell::Cell::new(None),
        })
    }
}

impl<W: crate::Wire> crate::Request<W> for rc::Rc<Query<W>> {
    fn write(&self, out: W::Out<'_>) -> Result<crate::Whole<'_>, crate::Wrong> {
        W::write(self, out)
    }

    fn limit(&self) -> u32 {
        self.limit
    }

    fn sent(&self, is_used: bool) {
        self.sent.set(Some(is_used));
    }
}
