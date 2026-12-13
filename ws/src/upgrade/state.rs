use sark_core::http::field;

use crate::upgrade::{Error, FieldError, Need};

#[derive(Clone, Copy)]
enum Part {
    Protocol,
    Version,
}

#[repr(transparent)]
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct State(u8);

impl State {
    const PRESENT: u8 = 1 << 0;
    const WEBSOCKET: u8 = 1 << 1;

    pub(super) fn push(&mut self, value: &[u8]) -> Result<(), Error> {
        let mut next = *self;
        for raw in value.split(|byte| *byte == b',') {
            let item = field::Error::trim_ows(raw);
            if item.is_empty() {
                continue;
            }
            let (protocol, version) = match item.iter().position(|byte| *byte == b'/') {
                Some(index) => {
                    let version = &item[index + 1..];
                    if let Some(offset) = version.iter().position(|byte| *byte == b'/') {
                        return Err(Error::Field(FieldError::Slash {
                            offset: start(value, version) + offset,
                        }));
                    }
                    (&item[..index], Some(version))
                }
                None => (item, None),
            };
            validate(value, protocol, Part::Protocol)?;
            if let Some(version) = version {
                validate(value, version, Part::Version)?;
            }
            next.0 |= Self::PRESENT;
            if item.eq_ignore_ascii_case(b"websocket") {
                next.0 |= Self::WEBSOCKET;
            }
        }
        if next.0 & Self::PRESENT == 0 {
            return Err(Error::Field(FieldError::Missing {
                actual: value.len(),
            }));
        }
        *self = next;
        Ok(())
    }

    pub(super) const fn require(self) -> Result<(), Error> {
        if self.0 & Self::PRESENT == 0 {
            Err(Error::Missing(Need::Upgrade))
        } else if self.0 & Self::WEBSOCKET == 0 {
            Err(Error::Protocol)
        } else {
            Ok(())
        }
    }
}

fn start(field: &[u8], part: &[u8]) -> usize {
    part.as_ptr().addr() - field.as_ptr().addr()
}

fn validate(field: &[u8], value: &[u8], part: Part) -> Result<(), Error> {
    let bad = value
        .iter()
        .copied()
        .enumerate()
        .find(|item| !field::Error::is_name_byte(item.1));
    let (index, byte) = match bad {
        Some((index, byte)) => (index, Some(byte)),
        None if value.is_empty() => (0, None),
        None => return Ok(()),
    };
    let offset = start(field, value) + index;
    Err(Error::Field(match part {
        Part::Protocol => FieldError::Protocol { offset, byte },
        Part::Version => FieldError::Version { offset, byte },
    }))
}

const _: () = assert!(core::mem::size_of::<State>() == 1);
