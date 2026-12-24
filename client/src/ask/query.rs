use sark::reply;
use std::{cell, rc};

#[derive(Clone)]
pub struct Query {
    pub(crate) head: crate::Head,
    pub(crate) body: Option<reply::Load>,
    pub(crate) limit: u32,
    pub(crate) gzip: bool,
    /// it may be asked again also when it may have arrived
    pub(crate) is_free: bool,
    pub(crate) sent: cell::Cell<Option<bool>>,
}

impl Query {
    pub(crate) fn new(verb: sark::Verb, path: &str) -> Result<Self, crate::Wrong> {
        use dope_manifold::desk::REPLY;
        Ok(Self {
            head: crate::Head::new(verb, path)?,
            body: None,
            limit: REPLY,
            gzip: true,
            is_free: verb.is_idempotent(),
            sent: cell::Cell::new(None),
        })
    }
}

impl crate::Request for rc::Rc<Query> {
    fn write(&self, out: crate::Out<'_>) -> Result<crate::Whole<'_>, crate::Wrong> {
        let mut lines = out.start(&self.head);
        if self.gzip {
            lines = lines.gzip();
        }
        match &self.body {
            Some(body) => lines.load(body),
            None => lines.end(),
        }
    }

    fn limit(&self) -> u32 {
        self.limit
    }

    fn sent(&self, is_used: bool) {
        self.sent.set(Some(is_used));
    }
}
