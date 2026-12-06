use core::{marker, mem, num, ops::ControlFlow, ptr, slice};

use scan::state;

mod axis;
pub mod ban;
mod error;
mod limit;
pub(in crate::h1) mod scan;
mod size;
mod syntax;
pub mod trailer;

pub use axis::Axis;
pub use error::Error;
pub(in crate::h1) use limit::Framing;
pub use limit::Limit;
pub use syntax::Syntax;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Boundary {
    More,
    End,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Fragment<'input, T = num::NonZero<usize>> {
    More(usize),
    Data {
        consumed: num::NonZero<usize>,
        bytes: &'input [u8],
        boundary: Boundary,
    },
    Trailer(T),
    Complete {
        consumed: num::NonZero<usize>,
        /// The trailer suffix in this input, excluding the terminating empty line.
        /// It can start within a field when earlier input held its prefix.
        /// Use [`trailer::Pending`] to retain complete admitted field lines.
        bytes: &'input [u8],
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Active {
    Size(size::Size),
    SizeLf(size::Size),
    Data(num::NonZero<usize>),
    DataCr,
    DataLf,
    Trailer(state::State),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Framer {
    phase: ControlFlow<num::NonZero<u32>, Active>,
    wire_bytes: usize,
    body_bytes: usize,
}

impl Default for Framer {
    fn default() -> Self {
        Self::new()
    }
}

impl Framer {
    pub const fn new() -> Self {
        Self {
            phase: ControlFlow::Continue(Active::Size(size::Size::new())),
            wire_bytes: 0,
            body_bytes: 0,
        }
    }

    pub const fn wire_bytes(&self) -> usize {
        self.wire_bytes
    }

    pub const fn body_bytes(&self) -> usize {
        self.body_bytes
    }

    /// Completed trailer bytes including the final CRLF. This count does not bind an input source.
    pub fn trailer_bytes(&self) -> Option<num::NonZero<u32>> {
        self.phase.break_value()
    }

    pub fn reset(&mut self) {
        *self = Self::new();
    }

    pub fn scan<'input>(
        &mut self,
        input: &'input [u8],
        limits: &Limit,
    ) -> Result<Run<'input>, Error> {
        self.advance(input, limits.body_bytes, &limits.framing, usize::MAX)
    }

    pub fn decode<'input>(
        &mut self,
        input: &'input [u8],
        limits: &Limit,
        data: usize,
    ) -> Result<Fragment<'input>, Error> {
        self.advance(input, limits.body_bytes, &limits.framing, data)
    }

    pub(in crate::h1) fn advance<'input, M: scan::Mode<'input>>(
        &mut self,
        input: &'input [u8],
        max_body: usize,
        limits: &Framing,
        data: usize,
    ) -> Result<M, Error> {
        let ControlFlow::Continue(resident) = &mut self.phase else {
            return Ok(M::finished(input));
        };
        let mut active = *resident;
        let mut wire = self.wire_bytes;
        let mut body = self.body_bytes;
        let mut pos = 0usize;
        let output = 'scan: {
            while let Some(&byte) = input.get(pos) {
                match active {
                    Active::Size(size) => {
                        let offset = wire;
                        wire = Self::wire(wire, 1, limits)?;
                        let (size, progress) = size.scan(byte, offset, limits.line_bytes)?;
                        pos += 1;
                        active = if progress == size::Progress::Complete {
                            Active::SizeLf(size)
                        } else {
                            Active::Size(size)
                        };
                    }
                    Active::SizeLf(size) => {
                        let offset = wire;
                        wire = Self::wire(wire, 1, limits)?;
                        let size = size.finish(byte, offset, limits.line_bytes)?;
                        (body, active) = Self::check_size(body, size.value(), max_body, limits)?;
                        pos += 1;
                    }
                    Active::Data(left) => {
                        let tail = &input[pos..];
                        let Some(amount) = num::NonZero::new(left.get().min(tail.len()).min(data))
                        else {
                            break;
                        };
                        wire = Self::wire(wire, amount.get(), limits)?;
                        let bytes = &tail[..amount.get()];
                        let consumed = amount.saturating_add(pos);
                        pos = consumed.get();
                        let left = num::NonZero::new(left.get() - amount.get());
                        let boundary = if left.is_some() {
                            Boundary::More
                        } else {
                            Boundary::End
                        };
                        let output = M::data(consumed, bytes, boundary);
                        let phase = if output.is_some() {
                            &mut *resident
                        } else {
                            &mut active
                        };
                        match left {
                            Some(left) => *phase = Active::Data(left),
                            None => *phase = Active::DataCr,
                        }
                        if let Some(output) = output {
                            break 'scan output;
                        }
                    }
                    Active::DataCr => {
                        wire = Self::exact(wire, byte, b'\r', Syntax::DataCr, limits)?;
                        pos += 1;
                        active = Active::DataLf;
                    }
                    Active::DataLf => {
                        wire = Self::exact(wire, byte, b'\n', Syntax::DataLf, limits)?;
                        pos += 1;
                        active = Active::Size(size::Size::default());
                    }
                    Active::Trailer(state) => {
                        let cursor = trailer::Cursor { state, wire };
                        let (progress, bytes) = cursor.scan(&input[pos..], limits)?;
                        match progress {
                            trailer::Progress::More { next, consumed } => {
                                wire = next.wire;
                                *resident = Active::Trailer(next.state);
                                break 'scan match consumed {
                                    Some(consumed) => M::trailer(
                                        input,
                                        trailer::Pending {
                                            bytes,
                                            consumed: consumed.saturating_add(pos),
                                            cursor: next,
                                        },
                                    ),
                                    None => M::pending(input, pos),
                                };
                            }
                            trailer::Progress::Complete {
                                wire: end,
                                consumed,
                                trailers,
                            } => {
                                wire = end;
                                self.phase = ControlFlow::Break(trailers);
                                break 'scan M::complete(
                                    input,
                                    consumed.saturating_add(pos),
                                    bytes,
                                );
                            }
                        }
                    }
                }
            }
            *resident = active;
            M::pending(input, pos)
        };
        self.wire_bytes = wire;
        self.body_bytes = body;
        Ok(output)
    }

    fn wire(current: usize, amount: usize, limits: &Framing) -> Result<usize, Error> {
        let actual = current.checked_add(amount).ok_or(Error::Overflow {
            axis: Axis::Wire,
            value: current,
            added: amount,
        })?;
        if actual > limits.wire_bytes {
            return Err(Error::Limit {
                axis: Axis::Wire,
                actual,
                maximum: limits.wire_bytes,
            });
        }
        Ok(actual)
    }

    fn exact(
        wire: usize,
        byte: u8,
        expected: u8,
        syntax: Syntax,
        limits: &Framing,
    ) -> Result<usize, Error> {
        let offset = wire;
        let actual = Self::wire(wire, 1, limits)?;
        if byte == expected {
            Ok(actual)
        } else {
            Err(Error::Syntax {
                offset,
                syntax,
                actual: byte,
            })
        }
    }

    fn check_size(
        current: usize,
        size: usize,
        maximum: usize,
        limits: &Framing,
    ) -> Result<(usize, Active), Error> {
        let total = current.checked_add(size).ok_or(Error::Overflow {
            axis: Axis::Body,
            value: current,
            added: size,
        })?;
        if total > maximum {
            return Err(Error::Limit {
                axis: limits.body_axis,
                actual: total,
                maximum,
            });
        }
        let active = match num::NonZero::new(size) {
            Some(size) => Active::Data(size),
            None => Active::Trailer(state::State::new()),
        };
        Ok((total, active))
    }
}

const _: () = {
    assert!(mem::size_of::<Boundary>() == mem::size_of::<bool>());
    assert!(mem::align_of::<Boundary>() == mem::align_of::<bool>());
    assert!(mem::size_of::<Framer>() <= 6 * mem::size_of::<usize>());
    assert!(!mem::needs_drop::<Framer>());
};

#[must_use]
pub struct Run<'input> {
    source: ptr::NonNull<u8>,
    state: usize,
    borrow: marker::PhantomData<&'input [u8]>,
}

impl<'input> Run<'input> {
    const COMPLETE: usize = 1 << (usize::BITS - 1);

    /// A scan that stopped before the input ran out, having consumed the
    /// `scanned` bytes of `input` the scan loop read.
    pub(in crate::h1::chunk) fn pending(input: &'input [u8], scanned: usize) -> Self {
        Self {
            source: ptr::NonNull::from(input).cast(),
            state: scanned,
            borrow: marker::PhantomData,
        }
    }

    /// A scan that consumed the whole chunk framing: the `scanned` bytes of
    /// `input` the scan loop read.
    pub(in crate::h1::chunk) fn complete(input: &'input [u8], scanned: usize) -> Self {
        Self {
            source: ptr::NonNull::from(input).cast(),
            state: scanned | Self::COMPLETE,
            borrow: marker::PhantomData,
        }
    }

    pub const fn is_complete(&self) -> bool {
        self.state & Self::COMPLETE != 0
    }

    pub const fn into_slice(self) -> &'input [u8] {
        let len = self.state & !Self::COMPLETE;
        // SAFETY: constructors retain the full input's provenance and borrow;
        // the scan proves this prefix fits. Slice lengths are at most isize::MAX,
        // so their scanned count cannot set COMPLETE.
        unsafe { slice::from_raw_parts(self.source.as_ptr(), len) }
    }
}

const _: () = {
    assert!(mem::size_of::<Run<'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Run<'static>>() == mem::align_of::<usize>());
    assert!(!mem::needs_drop::<Run<'static>>());
};
