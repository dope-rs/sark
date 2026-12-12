use crate::field::metadata::hpack::decode::mode::Output as _;
use crate::{
    field::metadata::{
        block::{self, buffer},
        hpack::huffman::{decoder, source},
        strings::{Cursor, Encoding},
    },
    payload::compress::dynamic::insert::{self, write},
};
use o3::buffer::write::Sink;

use crate::field::metadata::hpack::decode::{
    self, Admission, decoder::literal, limit, mode, strings,
};

#[repr(u8)]
pub(in crate::field::metadata::hpack::decode) enum Outcome {
    Stored,
    Overflow,
}

const _: () = assert!(std::mem::size_of::<Outcome>() == std::mem::size_of::<bool>());

fn failed(
    failure: decoder::Failure<insert::Writer<'_, impl write::Phase>, write::Error>,
) -> Result<Outcome, decode::Error> {
    let progress = failure.progress;
    let cause = failure.cause;
    failure.sink.rollback();
    match cause {
        decoder::DecodeError::InvalidEncoding(cause) => Err(decode::Error::encoding(
            decoder::DecodeError::InvalidEncoding(cause),
            progress,
        )),
        decoder::DecodeError::Sink(write::Error::Capacity { .. } | write::Error::Length { .. }) => {
            Ok(Outcome::Overflow)
        }
    }
}

pub(in crate::field::metadata::hpack::decode) fn feed(
    writer: insert::Writer<'_, impl write::Phase>,
    string: &mut limit::StringState,
    payload: &[u8],
) -> Result<Outcome, decode::Error> {
    match string.string.feed_into(payload, writer) {
        Ok(_) => Ok(Outcome::Stored),
        Err(failure) => failed(failure),
    }
}

pub(in crate::field::metadata::hpack::decode) fn store(
    writer: insert::Writer<'_, impl write::Phase>,
    encoded: strings::Encoded<'_>,
) -> Result<Outcome, decode::Error> {
    match encoded.encoding {
        Encoding::Huffman => {
            if let Err(failure) = source::Encoded::new(encoded.payload).write_to(writer) {
                return failed(failure);
            }
        }
        Encoding::Plain => {
            let mut writer = writer;
            match writer.write_slice(encoded.payload) {
                Ok(()) => {}
                Err(write::Error::Capacity { .. } | write::Error::Length { .. }) => {
                    writer.rollback();
                    return Ok(Outcome::Overflow);
                }
            }
        }
    }
    Ok(Outcome::Stored)
}

pub(in crate::field::metadata::hpack::decode) fn name<M: mode::Kind>(
    buf: &mut buffer::Buffer<block::Scan>,
    string: &mut limit::StringState,
    context: &literal::Literal,
    payload: &[u8],
) -> Result<(), decode::Error> {
    match M::RETENTION {
        strings::Retention::Retained => retain(buf, string, context.limit, payload),
        strings::Retention::Counted => discard(buf, string, context.index, context.limit, payload),
    }
}

pub(in crate::field::metadata::hpack::decode) fn value<M: mode::Kind>(
    buf: &mut buffer::Buffer<block::Value>,
    string: &mut limit::StringState,
    context: &mut literal::Named<M>,
    payload: &[u8],
    sink: &mut M,
) -> Result<(), M::Error> {
    let limit = context.limit();
    let index = context.index();
    match context.route() {
        mode::Route::Retain => retain(buf, string, limit, payload).map_err(Into::into),
        mode::Route::Count => discard(buf, string, index, limit, payload).map_err(Into::into),
        mode::Route::Validate(_) => {
            let (_, valid) = string
                .string
                .feed_into(payload, string.validation)
                .map_err(|failure| decode::Error::encoding(failure.cause, failure.progress))?;
            string.validation = valid;
            Ok(())
        }
        mode::Route::Direct(field) => field.write(sink, &mut string.string, payload),
        mode::Route::Scratch(field) => field.write(sink, &mut string.string, payload),
    }
}

fn retain(
    buf: &mut buffer::Buffer<impl buffer::Scanner>,
    string: &mut limit::StringState,
    limit: limit::Limit,
    payload: &[u8],
) -> Result<(), decode::Error> {
    match string.retention {
        strings::Retention::Counted => count(&mut string.string, payload),
        strings::Retention::Retained => append(string, buf.writer(limit.0), payload),
    }
}

/// Preserves fragment errors while discarding decoded bytes.
fn discard(
    buf: &mut buffer::Buffer<impl buffer::Scanner>,
    string: &mut limit::StringState,
    index: mode::Index,
    limit: limit::Limit,
    payload: &[u8],
) -> Result<(), decode::Error> {
    if matches!(index, mode::Index::Indexed)
        && matches!(
            limit.admit(string.string.decoded_len()),
            Admission::Admitted
        )
    {
        return append(string, buf.writer(0), payload);
    }
    count(&mut string.string, payload)
}

fn count(string: &mut Cursor, payload: &[u8]) -> Result<(), decode::Error> {
    string.feed_count(payload)?;
    Ok(())
}

fn append(
    string: &mut limit::StringState,
    writer: buffer::Writer<'_, impl buffer::Scanner>,
    payload: &[u8],
) -> Result<(), decode::Error> {
    match string.string.feed_into(payload, writer) {
        Ok((_, writer)) => {
            if !writer.is_retained() {
                string.retention = strings::Retention::Counted;
            }
            Ok(())
        }
        Err(failure) => {
            failure.sink.rollback();
            Err(decode::Error::retention(failure.cause, failure.progress))
        }
    }
}
