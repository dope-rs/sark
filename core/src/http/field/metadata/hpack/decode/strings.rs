use core::ops::ControlFlow;

use crate::http::field::metadata::{
    block::{self, buffer},
    hpack::huffman::{decoder::Decoder, source},
    map::record,
    strings,
};
use o3::buffer::write::Sink as _;

use crate::http::field::metadata::hpack::decode::{self, Admission, limit, mode};

pub(super) fn encoding(first: u8) -> strings::Encoding {
    if first & 0x80 == 0 {
        strings::Encoding::Plain
    } else {
        strings::Encoding::Huffman
    }
}

pub(super) struct Decoded {
    pub(super) len: usize,
    pub(super) retention: Retention,
}

impl Decoded {
    fn new(len: usize, retained: bool) -> Self {
        Self {
            len,
            retention: if retained {
                Retention::Retained
            } else {
                Retention::Counted
            },
        }
    }
}

#[repr(u8)]
#[derive(Clone, Copy)]
pub(super) enum Retention {
    Retained,
    Counted,
}

impl Retention {
    pub(super) fn admit(self, limit: limit::Limit, len: usize) -> Self {
        if matches!(self, Self::Retained) && matches!(limit.admit(len), Admission::Admitted) {
            Self::Retained
        } else {
            Self::Counted
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Encoded<'a> {
    pub(super) payload: &'a [u8],
    pub(super) encoding: strings::Encoding,
}

impl<'a> Encoded<'a> {
    pub(super) fn take(input: &mut &'a [u8]) -> Result<Self, decode::Error> {
        let (&first, mut tail) = input.split_first().ok_or(decode::Error::NeedMore)?;
        let (len, encoding) = match limit::LengthState::prefix(first) {
            ControlFlow::Break(parsed) => parsed,
            ControlFlow::Continue(mut number) => match number.feed(&mut tail)? {
                ControlFlow::Break(parsed) => parsed,
                ControlFlow::Continue(()) => return Err(decode::Error::NeedMore),
            },
        };
        let (payload, tail) = tail.split_at_checked(len).ok_or(decode::Error::NeedMore)?;
        *input = tail;
        Ok(Self { payload, encoding })
    }

    pub(super) fn emit<M: mode::Kind>(
        self,
        sink: &mut M,
        output: &mut impl mode::Output<M>,
    ) -> Result<Decoded, M::Error> {
        let mut cursor = strings::Cursor::new(self.payload.len(), self.encoding);
        output.write(sink, &mut cursor, self.payload)?;
        Ok(Decoded::new(
            cursor.finish().map_err(decode::Error::from)?,
            false,
        ))
    }

    /// Complete plain literals retain the caller's input borrow through emission.
    pub(super) fn try_retain<'b, S, T>(
        self,
        out: &'b mut buffer::Buffer<S>,
        limit: limit::Limit,
    ) -> Result<(usize, Option<T>), decode::Error>
    where
        'a: 'b,
        S: buffer::Scanner,
        T: From<record::Span<'b>> + From<&'b buffer::Buffer<S>>,
    {
        if matches!(self.encoding, strings::Encoding::Plain) {
            let len = self.payload.len();
            let retained = match limit.admit(len) {
                Admission::Admitted => Some(T::from(record::Span::from_slice(self.payload))),
                Admission::Exceeded => None,
            };
            return Ok((len, retained));
        }
        let decoded = huffman(source::Encoded::new(self.payload), out, limit.0)?;
        let retained = match decoded.retention {
            Retention::Retained => Some(T::from(&*out)),
            Retention::Counted => None,
        };
        Ok((decoded.len, retained))
    }

    pub(super) fn decode_into<S: buffer::Scanner>(
        self,
        out: &mut buffer::Buffer<S>,
        cap: usize,
    ) -> Result<Decoded, decode::Error> {
        if matches!(self.encoding, strings::Encoding::Huffman) {
            return huffman(source::Encoded::new(self.payload), out, cap);
        }
        out.clear();
        let mut writer = out.writer(cap);
        if let Err(error) = writer.write_slice(self.payload) {
            writer.rollback();
            return Err(decode::Error::Allocation(error));
        }
        Ok(Decoded::new(self.payload.len(), writer.is_retained()))
    }

    pub(super) fn decoded_len(self) -> Result<Decoded, decode::Error> {
        let len = match self.encoding {
            strings::Encoding::Huffman => source::Encoded::new(self.payload)
                .decoded_len()
                .map_err(decode::Error::from)?,
            strings::Encoding::Plain => self.payload.len(),
        };
        Ok(Decoded::new(len, false))
    }

    pub(super) fn validate(self) -> Result<(Decoded, block::Validation), decode::Error> {
        let (len, value) = match self.encoding {
            strings::Encoding::Plain => (
                self.payload.len(),
                block::Value::from_span(record::Span::from_slice(self.payload)),
            ),
            strings::Encoding::Huffman => {
                let (decoder, value, len) = Decoder::check(self.payload)
                    .map_err(|failure| decode::Error::encoding(failure.cause, failure.progress))?
                    .into_parts();
                decoder.finish()?;
                (len, value)
            }
        };
        Ok((Decoded::new(len, false), value.finish()))
    }
}

fn huffman<S: buffer::Scanner>(
    input: source::Encoded<'_>,
    out: &mut buffer::Buffer<S>,
    cap: usize,
) -> Result<Decoded, decode::Error> {
    out.clear();
    let (writer, len) = input.write_to(out.writer(cap)).map_err(|failure| {
        failure.sink.rollback();
        decode::Error::retention(failure.cause, failure.progress)
    })?;
    Ok(Decoded::new(len, writer.is_retained()))
}

const _: () = {
    assert!(core::mem::size_of::<Retention>() == core::mem::size_of::<bool>());
};
