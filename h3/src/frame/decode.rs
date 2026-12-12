use std::num::NonZero;

use dope_quic::wire::varint;

use crate::{
    frame::{self, Decoded, ParseError, Settings},
    sources,
};

pub(crate) struct Fragment {
    kind: varint::VarInt,
    remaining: NonZero<usize>,
}

#[derive(Default)]
pub(crate) enum Decoder {
    #[default]
    Header,
    Fragment(Fragment),
    Prefix {
        kind: varint::VarInt,
        head: u8,
        end: Option<NonZero<usize>>,
    },
}

pub(crate) struct Read<'a, I: sources::Chunks<'a>> {
    pub(crate) frame: Decoded<'a, I>,
    pub(crate) consumed: usize,
    pub(crate) fragment: Option<Fragment>,
}

impl Decoder {
    pub(crate) fn is_fragment(&self) -> bool {
        matches!(self, Self::Fragment(_))
    }

    pub(crate) fn consumed(fragment: Option<Fragment>) -> Self {
        fragment.map_or(Self::Header, Self::Fragment)
    }

    pub(crate) fn payload(kind: varint::VarInt, head: u8, end: usize) -> Self {
        Self::Prefix {
            kind,
            head,
            end: NonZero::new(end),
        }
    }

    pub(crate) fn decode<'a, S: crate::Source + ?Sized>(
        &mut self,
        input: &'a S,
        total: usize,
        limit: usize,
        finished: bool,
    ) -> Result<Read<'a, S::Chunks<'a>>, ParseError> {
        let mut cursor;
        let (kind, head, end) = 'header: {
            let kind = match *self {
                Self::Header => {
                    cursor = sources::Cursor::new(input.chunks(), total);
                    let kind = cursor.varint()?;
                    frame::check_kind(kind)?;
                    kind
                }
                Self::Fragment(ref fragment) => {
                    if total == 0 {
                        return Err(ParseError::NeedMore);
                    }
                    return Self::fragment(
                        fragment.kind,
                        fragment.remaining.get(),
                        0,
                        total,
                        finished,
                    );
                }
                Self::Prefix { kind, head, end } => {
                    let bound = end.map_or(total, NonZero::get);
                    if total < bound {
                        return Err(ParseError::NeedMore);
                    }
                    let head = usize::from(head);
                    cursor = sources::Cursor::new(input.chunks(), bound);
                    cursor.advance(head);
                    if end.is_some() {
                        break 'header (kind, head, bound);
                    }
                    kind
                }
            };
            let length = match cursor.varint() {
                Ok(value) => value,
                Err(cause) => {
                    if matches!(self, Self::Header) {
                        *self = Self::Prefix {
                            kind,
                            head: (total - cursor.remaining()) as u8,
                            end: None,
                        };
                    }
                    return Err(cause.into());
                }
            };
            let Ok(len) = usize::try_from(length.get()) else {
                return Err(ParseError::FrameTooLarge);
            };
            if len > limit {
                return Err(ParseError::FrameTooLarge);
            }
            let head = total - cursor.remaining();
            let end = head.checked_add(len).ok_or(ParseError::FrameTooLarge)?;
            (kind, head, end)
        };
        let len = end - head;
        let width = head as u8;
        let payload = || {
            cursor.bounded(len).ok_or_else(|| {
                *self = Self::payload(kind, width, end);
                ParseError::NeedMore
            })
        };
        let decoded = match kind {
            frame::TYPE_HEADERS => Decoded::Headers {
                block: payload()?.span(),
                head: width,
            },
            frame::TYPE_CANCEL_PUSH => Decoded::CancelPush {
                push_id: exact(payload()?)?,
            },
            frame::TYPE_SETTINGS => Decoded::Settings(Settings::from_cursor(payload()?)?),
            frame::TYPE_PUSH_PROMISE => {
                let mut payload = payload()?;
                let push_id = frame::decode_payload_varint(&mut payload)?;
                Decoded::PushPromise {
                    push_id,
                    block: payload.span(),
                    head: width,
                }
            }
            frame::TYPE_GOAWAY => Decoded::GoAway {
                id: exact(payload()?)?,
            },
            frame::TYPE_MAX_PUSH_ID => Decoded::MaxPushId {
                push_id: exact(payload()?)?,
            },
            _ => return Self::fragment(kind, len, head, total, finished),
        };
        Ok(Read {
            frame: decoded,
            consumed: end,
            fragment: None,
        })
    }

    fn fragment<'a, I: sources::Chunks<'a>>(
        kind: varint::VarInt,
        len: usize,
        head: usize,
        total: usize,
        finished: bool,
    ) -> Result<Read<'a, I>, ParseError> {
        let take = len.min(total - head);
        let consumed = head + take;
        let left = NonZero::new(len - take);
        if finished && left.is_some() {
            return Err(ParseError::NeedMore);
        }
        Ok(Read {
            frame: if kind == frame::TYPE_DATA {
                Decoded::Data(head..consumed)
            } else {
                Decoded::Unknown { kind: kind.get() }
            },
            consumed,
            fragment: left.map(|left| Fragment {
                kind,
                remaining: left,
            }),
        })
    }
}

fn exact<'a, I: sources::Chunks<'a>>(
    mut cursor: sources::Cursor<'a, I>,
) -> Result<varint::VarInt, ParseError> {
    let value = frame::decode_payload_varint(&mut cursor)?;
    if cursor.remaining() != 0 {
        return Err(ParseError::BadVarInt);
    }
    Ok(value)
}
