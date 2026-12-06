use std::{
    marker::PhantomData,
    mem::MaybeUninit,
    ptr::{self, NonNull},
};

use o3::buffer::{
    self, resident, segments,
    storage::{NonEmpty, Shared, inline},
};
use sark_h2::conn::event;

use crate::{
    Reason,
    message::{Body, Compression, Deframer, Error, Frame, HEADER_LEN, Header, State},
};

pub(crate) struct Complete<'a, 'd> {
    root: NonNull<State<'d>>,
    body: NonNull<Body<'d>>,
    scope: PhantomData<&'a mut State<'d>>,
}

impl<'d> Complete<'_, 'd> {
    pub(crate) fn len(&self) -> usize {
        // SAFETY: this lease keeps the projected body active through the read.
        unsafe { self.body.as_ref().header.len as usize }
    }

    pub(crate) fn take(self) -> Frame<'d> {
        // SAFETY: body is projected from this exclusively borrowed root. Move its only
        // owned field, then retire the old variant before reentering the deframer.
        let bytes = unsafe { ptr::read(ptr::addr_of!((*self.body.as_ptr()).bytes)) };
        unsafe {
            self.root
                .as_ptr()
                .write(State::Header(inline::Bytes::new()))
        };
        Frame { bytes }
    }
}

/// # Safety
/// The gRPC frame pool and retained input come from distinct allocations throughout this message.
pub(crate) unsafe fn next<'a, 'd, const N: usize>(
    deframer: &'a mut Deframer<'d>,
    mut input: [&mut event::raw::DataPayload<'d>; N],
    pool: &segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>,
) -> Result<Option<Result<Complete<'a, 'd>, Reason>>, Error> {
    const { assert!(N <= 1) };
    let mut root = NonNull::from(&mut deframer.state);
    // SAFETY: deframer lends its original exclusive root through the returned projection.
    let state = unsafe { root.as_mut() };
    loop {
        match state {
            State::Header(bytes) => {
                let Some(input) = input.first_mut() else {
                    return Ok(None);
                };
                if input.is_empty() {
                    return Ok(None);
                }
                input.copy_prefix(bytes);
                let Some(bytes) = bytes.as_ref().first_chunk::<HEADER_LEN>() else {
                    return Ok(None);
                };
                let header = match Header::try_new(bytes, deframer.max_message_len) {
                    Ok(header) => header,
                    Err(failure) => {
                        *state = State::Failed(failure);
                        return Err(failure.error(deframer.max_message_len));
                    }
                };
                *state = State::Body(Body {
                    header,
                    bytes: segments::raw::Retained::new(),
                });
            }
            State::Body(body) => {
                let left = body.header.len as usize - body.bytes.len();
                if left != 0 {
                    let Some(input) = input.first_mut() else {
                        return Ok(None);
                    };
                    // SAFETY: the connection's input pool and RPC frame pool are distinct.
                    let amount = unsafe { input.move_prefix(&mut body.bytes, pool, left) }
                        .map_err(Error::Transfer)?;
                    if amount != left {
                        return Ok(None);
                    }
                }
                return Ok(Some(match body.header.compression {
                    Compression::Plain => Ok(Complete {
                        root,
                        body: NonNull::from(body),
                        scope: PhantomData,
                    }),
                    Compression::Compressed => Err(Reason::Compression),
                }));
            }
            State::Failed(failure) => return Err(failure.error(deframer.max_message_len)),
        }
    }
}

// SAFETY: the immutable frame keeps exactly its admitted byte partition live.
unsafe impl buffer::raw::Initializer for &Frame<'_> {
    fn len(&self) -> usize {
        Frame::len(self)
    }

    unsafe fn initialize(self, target: &mut [MaybeUninit<u8>]) {
        // SAFETY: the immutable partition covers the entire admitted, disjoint destination.
        unsafe {
            buffer::raw::IteratorExt::copy_to(self.bytes.chunks(), target.as_mut_ptr().cast())
        };
    }
}
