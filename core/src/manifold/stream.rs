//! Static HTTP stream emission shared by protocol carriers.

use crate::manifold;

/// Whether one semantic stream event owns the peer's end marker.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum Boundary {
    #[default]
    More,
    End,
}

const _: () = {
    assert!(core::mem::size_of::<Boundary>() == core::mem::size_of::<bool>());
    assert!(core::mem::align_of::<Boundary>() == core::mem::align_of::<bool>());
};

/// Position of one field section in an HTTP message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Section {
    Initial,
    Trailing,
}

const _: () = {
    assert!(core::mem::size_of::<Section>() == core::mem::size_of::<bool>());
    assert!(core::mem::align_of::<Section>() == core::mem::align_of::<bool>());
};

/// Carrier-packed stream identity and end marker.
pub trait Message: Copy {
    type Key: manifold::raw::Key;

    fn key(self) -> Self::Key;

    fn boundary(self) -> Boundary;
}
