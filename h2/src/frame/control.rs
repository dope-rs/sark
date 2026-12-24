use std::num;

/// a frame that speaks of the connection or of a stream, and brings nothing for a page
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Control<'a> {
    Reset(num::NonZeroU32),
    Settings(&'a [[u8; 6]]),
    Ack,
    Ping([u8; 8]),
    Goaway,
    Window {
        stream: Option<num::NonZeroU32>,
        more: num::NonZeroU32,
    },
    /// nobody asks what it says
    Other,
}

impl<'a> Control<'a> {
    #[inline(never)]
    pub(super) fn read(
        (kind, bits): (u8, u8),
        stream: Option<num::NonZeroU32>,
        body: &'a [u8],
    ) -> Result<Self, crate::Fault> {
        use crate::frame::{
            flag::ACK,
            is_self,
            kind::{GOAWAY, MORE, PING, PRIORITY, PROMISE, RESET, SETTINGS, WINDOW},
        };
        const BAD: crate::Fault = crate::Fault::BAD;
        const SIZE: crate::Fault = crate::Fault::SIZE;
        let is_ack = bits & ACK != 0;
        Ok(match kind {
            PRIORITY => match (stream, body.try_into()) {
                (None, _) => return Err(BAD),
                (_, Err(_width)) => return Err(crate::Fault { stream, ..SIZE }),
                (Some(stream), Ok(weight)) if is_self(stream, weight) => return Err(BAD),
                (Some(_), Ok(_)) => Self::Other,
            },
            RESET => match stream {
                Some(stream) if body.len() == 4 => Self::Reset(stream),
                Some(_) => return Err(SIZE),
                None => return Err(BAD),
            },
            SETTINGS | PING | GOAWAY if stream.is_some() => return Err(BAD),
            SETTINGS => match body.as_chunks() {
                ([], []) if is_ack => Self::Ack,
                (rows, []) if !is_ack => Self::Settings(rows),
                _ => return Err(SIZE),
            },
            PROMISE | MORE => return Err(BAD),
            PING => match body.try_into() {
                Ok(_) if is_ack => Self::Other,
                Ok(data) => Self::Ping(data),
                Err(_width) => return Err(SIZE),
            },
            GOAWAY if body.len() < 8 => return Err(SIZE),
            GOAWAY => Self::Goaway,
            WINDOW => {
                use crate::frame::MASK;
                let n = u32::from_be_bytes(body.try_into().map_err(|_width| SIZE)?) & MASK;
                Self::Window {
                    stream,
                    more: num::NonZeroU32::new(n).ok_or(crate::Fault { stream, ..BAD })?,
                }
            }
            _ => Self::Other,
        })
    }
}
