use std::{
    convert,
    mem::{MaybeUninit, replace},
    ptr,
};

use o3::{
    buffer::{self, hold, resident, segments, storage, storage::inline},
    mem,
};
use sark_core::{
    duplex::input,
    life::{self, exchange, owners::Projection},
    manifold::stream::Boundary,
};
use sark_http::{
    field::metadata::{
        block,
        hpack::decode,
        packed,
        section::{
            rules,
            state::{RetainedHead, Selected},
        },
    },
    owner::{self, cause},
};

use crate::{conn::outputs::payloads, frame, frame::numbers, server::payload, stream};

/// Smallest contiguous prefix owner that can always join one retained DATA
/// body without first consuming protocol state.
#[doc(hidden)]
pub const MIN_RETAINED_WRITE_PREFIX_CAPACITY: usize = frame::HEADER_LEN + payloads::INLINE_PREFIX;

/// Exact header admission and semantic validation that rejected a stream.
#[derive(Clone, Copy, Debug)]
pub struct Rejected {
    pub admit: decode::Admission,
    pub sealed: block::Validation,
    pub finished: block::Validation,
}

const _: () = assert!(size_of::<Option<Rejected>>() == 3);

#[derive(Debug)]
pub enum Event<
    'd,
    R: crate::Role,
    S = Selected<rules::RetainRaw>,
    B = packed::Decoded,
    E: Evidence = Retirement,
> {
    PrefaceComplete,
    SettingsApplied,
    SettingsAck,
    Ping {
        ack: frame::Ack,
        opaque: [u8; 8],
    },
    GoAway {
        last_stream_id: stream::Id,
        error: numbers::ErrorCode,
        debug: raw::DataPayload<'d>,
    },
    Head {
        stream_id: stream::Key,
        head: RetainedHead<B, S, R>,
        boundary: Boundary,
    },
    Trailers {
        stream_id: stream::Key,
        head: RetainedHead<B, S, ()>,
        boundary: Boundary,
    },
    Data {
        stream_id: stream::Key,
        data: raw::DataPayload<'d>,
        boundary: Boundary,
    },
    StreamReset {
        stream_id: stream::Key,
        error: numbers::ErrorCode,
        /// Retained DATA canceled atomically by this peer reset.
        #[doc(hidden)]
        retired: Option<E::Retired>,
        validation: Option<Rejected>,
    },
    /// A late peer reset retired retained DATA for a stream whose semantic
    /// state was already terminal. The owner has already been dropped by the
    /// H2 egress ledger; this is exact lifecycle evidence for that release.
    EgressRetired {
        write: E::Retired,
    },
    PushPromise {
        stream_id: stream::Id,
        promised_stream_id: stream::Key,
        head: RetainedHead<B, S, ()>,
    },
}

impl<'d, S, B, E: Evidence, R: crate::Role> From<(stream::Key, Boundary, RetainedHead<B, S, R>)>
    for Event<'d, R, S, B, E>
{
    fn from((key, boundary, head): (stream::Key, Boundary, RetainedHead<B, S, R>)) -> Self {
        Self::Head {
            stream_id: key,
            head,
            boundary,
        }
    }
}

impl<'d, S, B, E: Evidence, R: crate::Role> From<(stream::Key, Boundary, RetainedHead<B, S, ()>)>
    for Event<'d, R, S, B, E>
{
    fn from((key, boundary, head): (stream::Key, Boundary, RetainedHead<B, S, ()>)) -> Self {
        Self::Trailers {
            stream_id: key,
            head,
            boundary,
        }
    }
}

#[doc(hidden)]
/// Copyable lifecycle metadata emitted after the retained owner is released.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retirement {
    /// Exact generational stream owner of the retained DATA range.
    pub stream_id: stream::Key,
    /// Bytes projected from a retained owner. DATA headers and copied inline
    /// protocol prefixes carry no allocation owner and are excluded.
    pub charge: hold::Charge,
}

#[doc(hidden)]
pub trait Evidence: Sized {
    type Retired: PartialEq + Eq;

    #[doc(hidden)]
    const OBSERVED: bool;

    #[doc(hidden)]
    fn project(write: Retirement) -> Option<Self::Retired>;
}

impl Evidence for Retirement {
    type Retired = Self;
    const OBSERVED: bool = true;

    fn project(write: Retirement) -> Option<Self::Retired> {
        Some(write)
    }
}

#[doc(hidden)]
pub enum Ignore {}

impl Evidence for Ignore {
    type Retired = convert::Infallible;
    const OBSERVED: bool = false;

    fn project(_: Retirement) -> Option<Self::Retired> {
        None
    }
}

impl Retirement {
    pub fn release<C: Copy, M: life::Mode<C, stream::Key>>(
        self,
        mode: &mut M,
        conn: C,
        cause: cause::Staging,
    ) {
        Projection::new(mode).apply(owner::Effect::new(
            exchange::Id::new(conn, self.stream_id),
            self.charge,
            owner::Change::StagingReleased(cause),
        ));
    }
}

const _: () = {
    assert!(size_of::<Ignore>() == 0);
    assert!(size_of::<Option<convert::Infallible>>() == 0);
};

#[derive(Debug)]
pub struct Buf<'d> {
    pub(in crate::conn) root: MaybeUninit<
        mem::raw::Owner<
            segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
        >,
    >,
    pub(in crate::conn) key: segments::raw::Key,
}

pub mod raw;

impl<'d> Buf<'d> {
    pub(crate) const fn new() -> Self {
        Self {
            root: MaybeUninit::uninit(),
            key: segments::raw::Key::EMPTY,
        }
    }

    /// # Safety
    /// The two disjoint keys belong to this same native connection's segments::raw::Header.
    unsafe fn append(&mut self, source: &mut Self) -> Result<(), segments::Error> {
        if source.key.is_empty() {
            return Ok(());
        }
        if self.key.is_empty() {
            self.root.write(unsafe { source.root.assume_init_read() });
            self.key = replace(&mut source.key, segments::raw::Key::EMPTY);
            return Ok(());
        }
        unsafe {
            self.key
                .try_join(self.root.assume_init_ref().get(), &mut source.key)?;
            source.root.assume_init_drop();
        }
        Ok(())
    }

    /// # Safety
    /// TAKE=false consumes all byte ownership and requires suppressing this Buf's Drop.
    unsafe fn data<const TAKE: bool>(
        &mut self,
    ) -> Option<segments::raw::Data<'d, convert::Infallible, convert::Infallible>> {
        if self.key.is_empty() {
            return None;
        }
        let root = unsafe { self.root.assume_init_read() };
        let key = if TAKE {
            replace(&mut self.key, segments::raw::Key::EMPTY)
        } else {
            unsafe { ptr::read(&self.key) }
        };
        Some(unsafe { key.into_data(root) })
    }

    pub fn is_empty(&self) -> bool {
        self.key.is_empty()
    }

    pub fn len(&self) -> usize {
        if self.key.is_empty() {
            0
        } else {
            unsafe { self.root.assume_init_ref().get().len(&self.key) }
        }
    }

    pub fn count(&self) -> segments::Count {
        if self.key.is_empty() {
            segments::Count::EMPTY
        } else {
            unsafe { self.root.assume_init_ref().get().count(&self.key) }
        }
    }

    pub fn contiguous(&self) -> Option<&[u8]> {
        if self.key.is_empty() {
            Some(&[])
        } else {
            unsafe { self.root.assume_init_ref().get().contiguous(&self.key) }
        }
    }

    pub fn copy_prefix<const CAP: usize, L: buffer::raw::Length>(
        &mut self,
        bytes: &mut inline::Bytes<CAP, L>,
    ) {
        let whole = self.len();
        let mut output = bytes.fit(whole);
        let amount = output.as_mut().len();
        if amount == 0 {
            return;
        }
        unsafe {
            self.key
                .copy_prefix(self.root.assume_init_ref().get(), output.as_mut(), whole);
            if amount == whole {
                self.root.assume_init_drop();
            }
        }
        output.commit();
    }
}

impl Drop for Buf<'_> {
    fn drop(&mut self) {
        if !self.key.is_empty() {
            unsafe {
                self.key.clear(self.root.assume_init_ref().get());
                self.root.assume_init_drop();
            }
        }
    }
}

impl<'d> input::Buf<'d> for Buf<'d> {
    type Input = raw::DataPayload<'d>;
    type Error = payload::Error;
    type Receipt = ();

    fn state(&self) -> input::Buffer {
        if self.is_empty() {
            input::Buffer::Empty
        } else {
            input::Buffer::Queued
        }
    }

    fn push(&mut self, input: Self::Input) -> Result<(), mem::Rejected<Self::Input, Self::Error>> {
        // SAFETY: the private H2 Input issuer and its selected event retain this exact native Header.
        unsafe { input.try_append(self) }.map_err(|rejected| {
            let (input, error) = rejected.into_parts();
            mem::Rejected::new(input, payload::Error::Segments(error))
        })
    }

    fn take(&mut self) -> input::Take<'d, Self::Receipt> {
        match unsafe { self.data::<true>() } {
            None => input::Take::Empty,
            Some(input) => input::Take::Item {
                input: input.into_inline(),
                receipt: (),
            },
        }
    }
}
