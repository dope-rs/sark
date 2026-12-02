use o3::buffer::storage::Shared;
use std::mem::{self, MaybeUninit};

use o3::{
    buffer::{
        resident,
        segments,
        storage::NonEmpty,
    },
    depot::arena::linked,
    mem::raw::Owner,
};
use prost::bytes::Buf;
use sark_h2::conn::event;

use crate::Reason;

mod deframer;

pub use deframer::Deframer;

pub const HEADER_LEN: usize = 5;

#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub struct Plain;

#[derive(Clone, Copy, Default, Eq, PartialEq)]
#[repr(u8)]
pub enum Compression {
    #[default]
    Plain,
    Compressed,
}

const _: () = assert!(mem::size_of::<Compression>() == mem::size_of::<bool>());
const _: () = assert!(mem::align_of::<Compression>() == mem::align_of::<bool>());

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Wire {
    compression: Compression,
}

pub struct Frame<'d, S = Plain> {
    root: MaybeUninit<Owner<segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>>>,
    key: segments::raw::Key,
    state: S,
}

impl<S: PartialEq> PartialEq for Frame<'_, S> {
    fn eq(&self, other: &Self) -> bool {
        self.state == other.state && Cursor::new(self).is_equal(&mut Cursor::new(other))
    }
}

impl<S: Eq> Eq for Frame<'_, S> {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    BadCompressionFlag(u8),
    MessageTooLarge { len: usize, max: usize },
    Incomplete,
    LengthOverflow { len: usize },
    Transfer(segments::Error),
}

impl Error {
    pub(crate) fn code(&self) -> crate::Code {
        match self {
            Self::BadCompressionFlag(_) | Self::Incomplete => crate::Code::Internal,
            Self::MessageTooLarge { .. } => crate::Code::ResourceExhausted,
            Self::Transfer(error) => match error {
                segments::Error::SegmentCapacity(_)
                | segments::Error::ChainCapacity(_)
                | segments::Error::Retain(_) => crate::Code::ResourceExhausted,
                segments::Error::Count(_)
                | segments::Error::Logical(_)
                | segments::Error::Resident(_)
                | segments::Error::Boundary(_) => crate::Code::Internal,
            },
            Self::LengthOverflow { .. } => crate::Code::Internal,
        }
    }
}

impl<'d, S> Frame<'d, S> {
    fn empty(state: S) -> Self {
        Self {
            root: MaybeUninit::uninit(),
            key: segments::raw::Key::EMPTY,
            state,
        }
    }

    pub fn cursor(&self) -> Cursor<'_, 'd> {
        Cursor::new(self)
    }

    pub fn is_empty(&self) -> bool {
        self.key.is_empty()
    }
}

impl Frame<'_> {
    pub fn try_header(mode: Compression, len: usize) -> Result<[u8; HEADER_LEN], Error> {
        if len > u32::MAX as usize {
            return Err(Error::LengthOverflow { len });
        }
        Ok(Self::header(mode, len as u32))
    }

    pub(crate) fn header(mode: Compression, len: u32) -> [u8; HEADER_LEN] {
        let bytes = len.to_be_bytes();
        let flag = match mode {
            Compression::Plain => 0,
            Compression::Compressed => 1,
        };
        [flag, bytes[0], bytes[1], bytes[2], bytes[3]]
    }
}

pub struct Cursor<'a, 'd> {
    parts: Option<linked::Iter<'a, NonEmpty<Shared<resident::State<'d>>>>>,
    current: &'a [u8],
    remaining: usize,
}

impl Cursor<'_, '_> {
    fn is_equal(&mut self, other: &mut Self) -> bool {
        if self.remaining() != other.remaining() {
            return false;
        }
        while self.remaining() != 0 {
            let left = self.chunk();
            let right = other.chunk();
            let len = left.len().min(right.len());
            if left[..len] != right[..len] {
                return false;
            }
            self.advance(len);
            other.advance(len);
        }
        true
    }
}

impl Buf for Cursor<'_, '_> {
    fn remaining(&self) -> usize {
        self.remaining
    }

    fn chunk(&self) -> &[u8] {
        self.current
    }

    fn advance(&mut self, count: usize) {
        let mut left = count.min(self.remaining);
        while left != 0 {
            let len = left.min(self.current.len());
            self.remaining -= len;
            left -= len;
            self.current = &self.current[len..];
            if self.current.is_empty() {
                self.current = match self.parts.as_mut() {
                    Some(parts) => match parts.next() {
                        Some(owner) => owner.as_ref(),
                        None => &[],
                    },
                    None => &[],
                };
            }
        }
    }
}

mod raw {
    use super::*;
    use std::{mem::ManuallyDrop, ptr};

    impl<S> Drop for Frame<'_, S> {
        fn drop(&mut self) {
            if !self.key.is_empty() {
                // SAFETY: the nonempty key retains this exact root and its sole partition.
                unsafe {
                    self.key.clear(self.root.assume_init_ref().get());
                    self.root.assume_init_drop();
                }
            }
        }
    }

    impl<'d, S> Frame<'d, S> {
        pub fn len(&self) -> usize {
            if self.key.is_empty() {
                return 0;
            }
            // SAFETY: only a successful first write installs this root and key together.
            unsafe { self.root.assume_init_ref().get().len(&self.key) }
        }

        pub(crate) fn usage(&self) -> segments::Plan {
            if self.key.is_empty() {
                return segments::Plan {
                    segments: 0,
                    chains: 0,
                };
            }
            // SAFETY: the same frame owns this root's sole partition.
            unsafe { self.root.assume_init_ref().get().usage(&self.key) }
        }
    }

    impl<'d> Frame<'d, Wire> {
        pub fn into_plain(self) -> Result<Frame<'d>, Reason> {
            match self.state.compression {
                Compression::Plain => {
                    let value = ManuallyDrop::new(self);
                    // SAFETY: Wire is Copy metadata; the original root and key move once.
                    Ok(unsafe {
                        Frame {
                            root: ptr::read(&value.root),
                            key: ptr::read(&value.key),
                            state: Plain,
                        }
                    })
                }
                Compression::Compressed => Err(Reason::Compression),
            }
        }

        pub(super) fn append(
            &mut self,
            input: &mut event::DataPayload<'d>,
            destination: &segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>,
            limit: usize,
        ) -> Result<usize, segments::Error> {
            if self.key.is_empty() {
                // SAFETY: this frame's uninitialized final root and empty key belong together.
                // The native input root and connection's destination were allocated separately.
                unsafe {
                    event::raw::move_prefix::<1>(
                        input,
                        destination,
                        &mut self.key,
                        [&mut self.root],
                        limit,
                    )
                }
            } else {
                // SAFETY: later writes use the already retained original destination root.
                let destination = unsafe { self.root.assume_init_ref().get() };
                unsafe {
                    event::raw::move_prefix::<0>(input, destination, &mut self.key, [], limit)
                }
            }
        }
    }

    // SAFETY: the immutable frame keeps exactly its admitted byte partition live.
    unsafe impl o3::buffer::raw::Initializer for &Frame<'_> {
        fn len(&self) -> usize {
            Frame::len(self)
        }

        unsafe fn initialize(self, target: &mut [MaybeUninit<u8>]) {
            if target.is_empty() {
                return;
            }
            // SAFETY: the same source length is positive, so its original root is initialized.
            let (_, parts) = unsafe { self.root.assume_init_ref().get().runs(&self.key) };
            let mut destination = target.as_mut_ptr().cast::<u8>();
            for part in parts {
                let bytes: &[u8] = part.as_ref();
                // SAFETY: these disjoint ordered runs exactly cover the admitted destination.
                unsafe {
                    destination.copy_from_nonoverlapping(bytes.as_ptr(), bytes.len());
                    destination = destination.add(bytes.len());
                }
            }
        }
    }

    impl<'a, 'd> Cursor<'a, 'd> {
        pub fn new<S>(frame: &'a Frame<'d, S>) -> Self {
            if frame.key.is_empty() {
                return Self {
                    parts: None,
                    current: &[],
                    remaining: 0,
                };
            }
            // SAFETY: this immutable frame loan keeps its original root and key live.
            let (remaining, mut parts) =
                unsafe { frame.root.assume_init_ref().get().runs(&frame.key) };
            let current = match parts.next() {
                Some(owner) => owner.as_ref(),
                None => &[],
            };
            Self {
                parts: Some(parts),
                current,
                remaining,
            }
        }
    }
}
