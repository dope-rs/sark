use std::{iter::FusedIterator, ops};

use o3::buffer::{bytes::scope, resident, segments::Shape};

use crate::{
    owner::{handoff, handoff::stage},
    payload::{owned, response},
    request::{Id, body::Retained},
};

/// Segmented bytes derived from one exact request.
#[derive(Debug)]
pub struct Segments<'d> {
    body: Shape<resident::Shared<'d>>,
    id: Id<'d>,
}

impl<'d> Segments<'d> {
    #[doc(hidden)]
    pub const fn new(id: Id<'d>, body: Shape<resident::Shared<'d>>) -> Self {
        Self { body, id }
    }

    #[doc(hidden)]
    pub const fn id(&self) -> Id<'d> {
        self.id
    }

    pub fn into_inner(self) -> Shape<resident::Shared<'d>> {
        self.body
    }

    pub fn try_clone(&self) -> Result<Self, owned::Error> {
        Ok(Self {
            body: Retained::Segments(&self.body).try_clone()?,
            id: self.id,
        })
    }
}

impl<'d> response::Body<'d> for Segments<'d> {
    type Bound = resident::bound::Unbounded;
    type Selected<S, B> = handoff::Selection<'d, S, B>;

    fn len(&self) -> usize {
        self.body.len()
    }

    fn as_slice(&self) -> Option<&[u8]> {
        self.body.contiguous()
    }

    fn segments(&self) -> impl ExactSizeIterator<Item = &[u8]> + FusedIterator {
        self.body.segments()
    }

    fn try_resolve<'req, H: scope::Source, O: stage::Body<'req, 'd>>(
        self,
        slot: &handoff::Slot<'req, 'd, H, O>,
    ) -> Result<Self::Selected<H::Selection, O>, owned::Error> {
        let Self { body, id } = self;
        Ok(slot.request(id, body))
    }
}

impl<'d> ops::Deref for Segments<'d> {
    type Target = Shape<resident::Shared<'d>>;

    fn deref(&self) -> &Self::Target {
        &self.body
    }
}
