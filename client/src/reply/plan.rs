use o3::buffer::{resident, segments::assembly::total};
use reply::detach::{Error, Part, Parts};

use crate::{protocol::response, reply};

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Mode {
    Detach,
    Copy,
}

const _: () = assert!(size_of::<Mode>() == 1);

pub(super) fn prepare(
    source: &mut reply::Scoped<'_, '_>,
    mode: Mode,
) -> Result<(usize, Parts), Error> {
    let mut bytes = 0;
    let mut parts = Parts::empty();
    add_fields(&mut source.headers, Part::Headers, &mut bytes, &mut parts)?;
    match mode {
        Mode::Detach => {
            let initial = bytes;
            bytes =
                source
                    .body
                    .try_prepare_owned(bytes)
                    .map_err(|(segment, cause)| match cause {
                        total::Error::Logical(cause) => Error::Overflow {
                            part: Part::Body,
                            current: cause.current,
                            added: cause.added,
                        },
                        cause => Error::MetadataCommit {
                            segment,
                            cause: cause.into(),
                        },
                    })?;
            if bytes != initial {
                parts = parts.with(Part::Body);
            }
        }
        Mode::Copy => add(source.body.len(), Part::Body, &mut bytes, &mut parts)?,
    }
    if let Some(fields) = source.trailers.as_mut() {
        add_fields(fields, Part::Trailers, &mut bytes, &mut parts)?;
    }
    Ok((bytes, parts))
}

fn add_fields(
    fields: &mut response::Fields<resident::Shared<'_>>,
    part: Part,
    bytes: &mut usize,
    parts: &mut Parts,
) -> Result<(), Error> {
    if let Some(owner) = fields.prepare() {
        add(owner.len(), part, bytes, parts)?;
    }
    Ok(())
}

fn add(added: usize, part: Part, bytes: &mut usize, parts: &mut Parts) -> Result<(), Error> {
    let Some(total) = bytes.checked_add(added) else {
        return Err(Error::Overflow {
            part,
            current: *bytes,
            added,
        });
    };
    *bytes = total;
    *parts = parts.with(part);
    Ok(())
}
