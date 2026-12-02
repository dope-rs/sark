use std::{mem, ops};

use o3::{
    buffer::{
        resident,
        segments,
        storage::{self, range},
    },
    mem::Rejected,
};

use crate::{
    payload::{owned, response},
    request::Id,
};

/// Contiguous bytes derived from one exact request.
///
/// Projection cannot extend the request owner's lifetime.
#[repr(C)]
pub struct Bytes<'d> {
    owner: storage::Shared<resident::State<'d>>,
    id: Id<'d>,
}

impl<'d> Bytes<'d> {
    #[doc(hidden)]
    pub fn from_shared(id: Id<'d>, owner: storage::Shared) -> Self {
        Self {
            owner: storage::Shared::<resident::State<'_>>::from(owner),
            id,
        }
    }

    #[doc(hidden)]
    pub const fn new(id: Id<'d>, owner: storage::Shared<resident::State<'d>>) -> Self {
        Self { owner, id }
    }

    pub fn as_slice(&self) -> &[u8] {
        self.owner.as_ref()
    }

    pub fn len(&self) -> usize {
        self.owner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.owner.is_empty()
    }

    pub fn into_inner(self) -> storage::Shared<resident::State<'d>> {
        self.owner
    }

    /// Narrows this request owner, retaining its identity on success and rejection.
    pub fn project(self, visible: ops::Range<usize>) -> Result<Self, Rejected<Self, range::Error>> {
        let Self { owner, id } = self;
        match owner.project(visible) {
            Ok(owner) => Ok(Self { owner, id }),
            Err(rejected) => {
                let (owner, error) = rejected.into_parts();
                Err(Rejected::new(Self { owner, id }, error))
            }
        }
    }

    #[doc(hidden)]
    pub const fn id(&self) -> Id<'d> {
        self.id
    }
}

impl<'d, Ranges: Copy + 'd> response::Body<'d, Ranges> for Bytes<'d> {
    type Bound = resident::bound::Unbounded;
    type Prepared = Option<(Id<'d>, storage::NonEmpty<storage::Shared<resident::State<'d>>>)>;

    fn len(&self) -> usize {
        Bytes::len(self)
    }
    fn as_slice(&self) -> Option<&[u8]> {
        Some(self.owner.as_ref())
    }

    fn try_prepare(self) -> Result<Self::Prepared, owned::Error> {
        let Self { owner, id } = self;
        Ok(match storage::NonEmpty::try_new(owner) {
            Ok(owner) => Some((id, owner)),
            Err(empty) => {
                drop(empty);
                None
            }
        })
    }

    fn store<
        'place,
        const DEFERRED_FIXED: bool,
        S,
        D: response::Destination<'place, 'd, S, Ranges>,
    >(
        body: Self::Prepared,
        place: D::Place,
        current: Option<Id<'d>>,
    ) -> D::Stored {
        match body {
            Some((id, body)) => {
                let body = segments::raw::Data::from(body);
                if current == Some(id) {
                    D::retained::<true>(place, body)
                } else {
                    D::retained::<false>(place, body)
                }
            }
            None => D::empty(place),
        }
    }
}

const _: () = assert!(mem::size_of::<Bytes<'static>>() == 5 * mem::size_of::<usize>());

impl AsRef<[u8]> for Bytes<'_> {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}
