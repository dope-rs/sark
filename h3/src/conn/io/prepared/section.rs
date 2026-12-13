use dope_quic::wire::varint;
use o3::buffer::{storage::inline, write::Sink};
use sark_core::http::{field, payload::response::Method};

use crate::{
    conn,
    conn::output,
    frame,
    qpack::{self, encoder},
    stream,
};

pub(in crate::conn) struct Section<'q, 'd> {
    pub(super) target: stream::Target,
    pub(in crate::conn::io) content: output::Content<'d>,
    pub(in crate::conn::io) qpack: encoder::Commit<'q>,
}

impl<'q> Section<'q, '_> {
    pub(in crate::conn) fn discard(self) {
        self.qpack.discard();
    }

    pub(in crate::conn) fn frame<S: field::Source>(
        target: stream::Target,
        encoder: &'q mut encoder::State,
        peer: Option<&frame::Settings>,
        source: S,
    ) -> Result<(Self, Option<Method>), conn::Error> {
        let prepared = encoder::Prepared::prepare(
            encoder,
            target.stream_id().get(),
            source,
            encoder::Peer::new(peer, ()),
        )
        .map_err(conn::Error::Encode)?;
        let (fields, peer) = Self::prepared(target, None, prepared)?;
        let ((), method) = peer.into_parts();
        Ok((fields, method))
    }

    pub(in crate::conn) fn prepared<C>(
        target: stream::Target,
        lead: Option<varint::VarInt>,
        prepared: encoder::Prepared<'q, C>,
    ) -> Result<(Self, C), conn::Error> {
        let (section, mut qpack, identity) = prepared.into_parts();
        let (prefix, packed) = 'wire: {
            let lines = section.lines();
            let prefix = section.prefix();
            let width = match prefix {
                qpack::Prefix::Pair([count, delta]) => {
                    let len = lines.len() + 2;
                    if lead.is_none() && len < 64 {
                        const { assert!(inline::CAPACITY >= 4) };
                        let head = [frame::TYPE_HEADERS.get() as u8, len as u8, count, delta];
                        let mut bytes = inline::Bytes::new();
                        let packed = bytes.write_pair(&head, lines).is_ok();
                        break 'wire (frame::Prefix::Inline(bytes), packed);
                    }
                    2
                }
                qpack::Prefix::Wide(_, len) => len,
            };
            let (kind, width) = match lead {
                Some(value) => (
                    frame::TYPE_PUSH_PROMISE,
                    width + usize::from(value.encoded_len()),
                ),
                None => (frame::TYPE_HEADERS, width),
            };
            let encoded = match frame::Header::for_payload(kind, width + lines.len()) {
                Ok(header) => {
                    frame::Prefix::try_encode(&(&header, lead, prefix), header.header_len + width)
                }
                Err(error) => Err(conn::Error::Parse(error)),
            };
            let mut prefix = match encoded {
                Ok(prefix) => prefix,
                Err(error) => {
                    qpack.discard_vec(section.into_lines());
                    return Err(error);
                }
            };
            let packed = match &mut prefix {
                frame::Prefix::Inline(bytes) => bytes.write_slice(lines).is_ok(),
                frame::Prefix::Owned(_) => false,
            };
            (prefix, packed)
        };
        let lines = section.into_lines();
        let payload = if packed {
            qpack.recycle(lines);
            None
        } else {
            Some(lines)
        };
        Ok((
            Self {
                target,
                content: output::Content::Wire { prefix, payload },
                qpack,
            },
            identity,
        ))
    }
}
