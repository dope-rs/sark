use std::ops;

use o3::buffer::{storage, write::consume};

use crate::{
    h1::head::request::{
        Route,
        trace::{self, sealed},
    },
    request::span::Span,
};

pub struct Owned {
    pub(in crate::h1::head::request) route: Route<storage::Owned>,
    pub(in crate::h1::head::request) context: trace::Context,
    pub(in crate::h1::head::request) line: Option<Span>,
}

impl Owned {
    pub fn context(&self) -> Option<trace::Context> {
        self.context.present()
    }

    pub fn into_source(self) -> storage::Owned {
        self.route.into_source()
    }

    pub fn with_parent(mut self, parent: &trace::Parent) -> Result<Self, consume::Error> {
        self.line = Some(sealed::rewrite(&mut self, parent)?);
        self.context = parent.context;
        Ok(self)
    }
}

impl ops::Deref for Owned {
    type Target = Route<storage::Owned>;

    fn deref(&self) -> &Self::Target {
        &self.route
    }
}

const _: () = assert!(size_of::<Owned>() == 88);
