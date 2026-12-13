//! Static HTTP stream emission shared by protocol carriers.

pub const FRONT: usize = 1024;

pub trait Home {
    fn home<const BITS: u32>(self) -> u64;
}

impl Home for u64 {
    fn home<const BITS: u32>(self) -> u64 {
        let lap = self.unbounded_shr(BITS) >> FRONT.trailing_zeros();
        u64::from((self as u32).wrapping_add(lap as u32))
    }
}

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
