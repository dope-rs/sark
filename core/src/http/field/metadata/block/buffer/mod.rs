use o3::{alloc, buffer::write::Sink};

use crate::http::field::metadata::{
    Decoded,
    block::{Name, Named, Scan, Validation, Value, Valued},
    hpack::huffman::{decoder::Decoder, source},
    map::record::Span,
};

mod sealed;
pub(in super::super) use sealed::Sealed;

/// The two native metadata scanners accepted by retained buffers.
pub trait Scanner: Sealed + Copy + for<'a> Extend<&'a u8> {
    type Proof: Copy;
    const EMPTY: Self;
}

impl Scanner for Scan {
    type Proof = Name;
    const EMPTY: Self = Self::new();
}

impl Scanner for Value {
    type Proof = Validation;
    const EMPTY: Self = Self::new();
}

/// Immutable bytes paired with their unfinished metadata scan.
#[derive(Clone, Copy)]
pub struct Prefix<'a, S: Scanner> {
    span: Span<'a>,
    scan: S,
}

impl<'a, S: Scanner> Prefix<'a, S> {
    pub(in crate::http) const fn from_scanned(span: Span<'a>, scan: S) -> Self {
        Self { span, scan }
    }
}

/// Reusable metadata storage that retains classification with its bytes.
pub struct Buffer<S: Scanner> {
    bytes: Vec<u8>,
    state: State<S>,
}

#[derive(Clone, Copy)]
enum State<S: Scanner> {
    Partial(S),
    Complete(S::Proof),
}

impl<S: Scanner> Buffer<S> {
    pub const fn new() -> Self {
        Self {
            bytes: Vec::new(),
            state: State::Partial(S::EMPTY),
        }
    }

    pub fn clear(&mut self) {
        self.bytes.clear();
        self.state = State::Partial(S::EMPTY);
    }

    pub(in super::super) fn huffman(
        &mut self,
        input: &[u8],
        limit: usize,
    ) -> Decoded<bool, alloc::Error> {
        self.clear();
        if input.len() <= limit.min(self.bytes.capacity()) / 2 {
            let mut scan = S::EMPTY;
            let staged = Decoder::stage(input, &mut self.bytes, &mut scan)?;
            let len = staged.commit().len();
            self.state = State::Partial(scan);
            return Ok((true, len));
        }
        let (writer, len) = source::Encoded::new(input)
            .write_to(self.writer(limit))
            .map_err(|failure| {
                failure.sink.rollback();
                (failure.cause, failure.progress)
            })?;
        Ok((writer.is_retained(), len))
    }

    pub fn copy_prefix(&mut self, prefix: Prefix<'_, S>) -> Result<(), alloc::Error> {
        self.replace(prefix.span, State::Partial(prefix.scan))
    }

    fn replace(&mut self, span: Span<'_>, state: State<S>) -> Result<(), alloc::Error> {
        self.clear();
        let (first, second) = span.parts();
        self.bytes.write_slices([first, second])?;
        self.state = state;
        Ok(())
    }

    fn append(&mut self, bytes: &[u8], scan: &mut S) {
        self.bytes.extend_from_slice(bytes);
        scan.extend(bytes);
    }

    pub fn writer(&mut self, limit: usize) -> Writer<'_, S> {
        let mark = (self.bytes.len(), self.state);
        Writer {
            buffer: self,
            mark,
            limit,
            retained: true,
        }
    }
}

impl<S: Scanner> Default for Buffer<S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<'a> From<&'a Buffer<Scan>> for Named<'a> {
    fn from(buf: &'a Buffer<Scan>) -> Self {
        Self::from_scanned(
            Span::from_slice(&buf.bytes),
            match buf.state {
                State::Partial(scan) => scan.finish(),
                State::Complete(name) => name,
            },
        )
    }
}

impl Buffer<Scan> {
    pub fn copy_from(&mut self, name: Named<'_>) -> Result<(), alloc::Error> {
        self.replace(name.span(), State::Complete(name.proof()))
    }
}

impl<'a> From<&'a Buffer<Value>> for Valued<'a> {
    fn from(buf: &'a Buffer<Value>) -> Self {
        Self::from_scanned(
            Span::from_slice(&buf.bytes),
            match buf.state {
                State::Partial(scan) => scan.finish(),
                State::Complete(value) => value,
            },
        )
    }
}

/// One append transaction, including its owner-bound rollback checkpoint.
pub struct Writer<'a, S: Scanner> {
    buffer: &'a mut Buffer<S>,
    mark: (usize, State<S>),
    limit: usize,
    retained: bool,
}

impl<S: Scanner> Writer<'_, S> {
    pub const fn is_retained(&self) -> bool {
        self.retained
    }

    pub fn rollback(self) {
        self.buffer.bytes.truncate(self.mark.0);
        self.buffer.state = self.mark.1;
    }

    fn reserve(&mut self, end: Option<usize>) -> Result<Option<S>, alloc::Error> {
        if !self.retained {
            return Ok(None);
        }
        let Some(end) = end.filter(|&end| end <= self.limit) else {
            self.retained = false;
            return Ok(None);
        };
        let extra = end - self.buffer.bytes.len();
        if extra == 0 {
            return Ok(None);
        }
        alloc::Global.try_reserve(&mut self.buffer.bytes, extra)?;
        Ok(Some(match self.buffer.state {
            State::Partial(scan) => scan,
            State::Complete(_) => {
                let mut scan = S::EMPTY;
                scan.extend(&self.buffer.bytes);
                scan
            }
        }))
    }
}

impl<S: Scanner> Sink for Writer<'_, S> {
    type Error = alloc::Error;

    fn write_byte(&mut self, byte: u8) -> Result<(), Self::Error> {
        let end = self.buffer.bytes.len().checked_add(1);
        if let Some(mut scan) = self.reserve(end)? {
            self.buffer.bytes.push(byte);
            scan.extend([&byte]);
            self.buffer.state = State::Partial(scan);
        }
        Ok(())
    }

    fn write_slice(&mut self, bytes: &[u8]) -> Result<(), Self::Error> {
        let end = self.buffer.bytes.len().checked_add(bytes.len());
        if let Some(mut scan) = self.reserve(end)? {
            self.buffer.append(bytes, &mut scan);
            self.buffer.state = State::Partial(scan);
        }
        Ok(())
    }

    fn write_slices<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), Self::Error> {
        let end = slices
            .iter()
            .try_fold(self.buffer.bytes.len(), |len, bytes| {
                len.checked_add(bytes.len())
            });
        if let Some(mut scan) = self.reserve(end)? {
            for bytes in slices {
                self.buffer.append(bytes, &mut scan);
            }
            self.buffer.state = State::Partial(scan);
        }
        Ok(())
    }
}
