use std::{num::NonZero, ops};

use o3::buffer::{storage, write::consume};

use crate::http::h1::head::request::{Route, trace};
use crate::request::span::Span;

pub struct Owned {
    pub(in crate::http::h1::head::request) route: Route<storage::Owned>,
    pub(in crate::http::h1::head::request) context: trace::Context,
    pub(in crate::http::h1::head::request) line: Option<Span>,
}

impl Owned {
    pub fn context(&self) -> Option<trace::Context> {
        self.context.present()
    }

    pub fn into_source(self) -> storage::Owned {
        self.route.into_source()
    }

    pub fn with_parent(mut self, parent: &trace::Parent) -> Result<Self, consume::Error> {
        const NAME: &[u8; 13] = b"traceparent: ";
        const _: () = assert!(NAME.len() + trace::Parent::BYTES + 2 == trace::Parent::HEADER_BYTES);
        let (start, width) = match self.line {
            Some(line) => (line.start(), line.len()),
            None => (self.route.line.target.end() + 11, 0),
        };
        let edit = storage::Padded::try_new(&mut self.route.source, start as u32, width as u32);
        let edit = match edit {
            Ok(edit) => edit,
            Err(error) => {
                let (growth, _) = error.into_parts();
                consume::Error::check(
                    self.route.end.get() as usize + growth.get(),
                    u32::MAX as usize,
                )?;
                return Err(error);
            }
        };
        let growth = edit.commit(NAME, &parent.to_bytes(), b' ', b"\r\n");
        if growth != 0 {
            let auth = self.route.line.auth;
            if auth.start() >= start + width {
                let at = NonZero::<u32>::MIN.saturating_add(auth.start() as u32 + growth);
                self.route.line.auth = auth.shifted_to(at);
            }
            self.route.end = self.route.end.saturating_add(growth);
        }
        let first = NonZero::<u32>::MIN.saturating_add(start as u32);
        self.line = Some(Span::from_start(width as u32 + growth).shifted_to(first));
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
