use core::num::NonZero;

use o3::buffer::pool::packed::fold::{self, Capture};
use sark_core::http::field::{
    self,
    base64::{self, Decoder, Encoded},
    metadata::{block, section::rules::RawSelection},
    scan::Match,
    text::percent,
};

use crate::{
    details::{Binary, Fault},
    protocol::section::{
        Failure, PREFIX,
        seal::{Field, Seal},
    },
};

pub(super) fn field<C: block::Initial>(
    mut field: fold::Field<'_, PREFIX>,
    seal: &mut Seal<impl RawSelection>,
) -> Result<(), Failure> {
    let (extra, name, value) = field.parts::<9>();
    let kind = seal
        .field::<C>(extra, name, value)
        .map_err(Failure::Timeout)?;
    let capture = match kind {
        Field::Ignore | Field::GrpcStatus | Field::Encoding => return Ok(()),
        Field::Text | Field::ContentType => match field::Value::try_visible(value) {
            Ok(_) => Capture::None,
            Err(field::Error::Empty | field::Error::InvalidByte { .. }) => return Ok(()),
        },
        Field::Binary => {
            let first = Match::find_end(b',', value);
            let edit = field.edit();
            return match first {
                Some(first) => joined(edit.join(), first),
                None => binary(edit, Binary::Metadata, Capture::None),
            };
        }
        Field::Details => {
            if Match::find_end(b',', value).is_some() {
                seal.fault(Fault::Details);
                return Ok(());
            }
            return binary(field.edit(), Binary::Details, Capture::Second);
        }
        Field::Message => {
            if field.start() == u32::MAX as usize {
                return Err(Failure::Capacity);
            }
            return percent::Decoder::repair(field).map_err(Failure::Message);
        }
        Field::Path => Capture::Second,
        Field::Authority => Capture::First,
        Field::Copy | Field::Method | Field::Scheme | Field::HttpStatus | Field::Te => {
            Capture::None
        }
    };
    field.keep(capture).map_err(Failure::from)
}

fn binary(
    mut edit: fold::Edit<'_, PREFIX>,
    field: Binary,
    capture: Capture,
) -> Result<(), Failure> {
    let (bytes, source) = edit.parts();
    let len = Decoder::new(bytes)
        .decode(source, 0)
        .map_err(|error| Failure::Binary { field, error })?;
    edit.finish(len, capture).map_err(Failure::from)
}

fn joined(mut chain: fold::Chain<'_, PREFIX>, mut at: NonZero<usize>) -> Result<(), Failure> {
    loop {
        let (input, tail) = chain.source().split_at(at.get() - 1);
        let next = Match::find_end(b',', &tail[1..]);
        let raw = Encoded::new(input).decoded_len().map_err(metadata)?;
        let mut part = chain.part(at, raw)?;
        let (bytes, source, dst) = part.parts();
        Decoder::new(bytes).decode(source, dst).map_err(metadata)?;
        match next {
            Some(split) => {
                chain = part.more();
                at = split;
            }
            None => {
                let mut tail = part.tail();
                let (bytes, source) = tail.parts();
                let len = Decoder::new(bytes).decode(source, 0).map_err(metadata)?;
                return tail.finish(len).map_err(Failure::from);
            }
        }
    }
}

fn metadata(error: base64::Error) -> Failure {
    Failure::Binary {
        field: Binary::Metadata,
        error,
    }
}
