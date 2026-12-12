use dope_quic::wire::varint;
use o3::buffer::write::Sink;
use sark_http::{field, payload::response::Method};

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
        kind: varint::VarInt,
        lead: Option<varint::VarInt>,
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
        let (fields, peer) = Self::prepared(target, kind, lead, prepared)?;
        let ((), method) = peer.into_parts();
        Ok((fields, method))
    }

    pub(in crate::conn) fn prepared<C>(
        target: stream::Target,
        kind: varint::VarInt,
        lead: Option<varint::VarInt>,
        prepared: encoder::Prepared<'q, C>,
    ) -> Result<(Self, C), conn::Error> {
        let (section, mut qpack, identity) = prepared.into_parts();
        let mut prefix = match Self::encode(&section, kind, lead) {
            Ok(prefix) => prefix,
            Err(error) => {
                qpack.discard_vec(section.into_lines());
                return Err(error);
            }
        };
        let lines = section.into_lines();
        let payload = if let frame::Prefix::Inline(bytes) = &mut prefix
            && bytes.write_slice(&lines).is_ok()
        {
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

    fn encode(
        section: &qpack::Section,
        kind: varint::VarInt,
        lead: Option<varint::VarInt>,
    ) -> Result<frame::Prefix, conn::Error> {
        let lead_len = match lead {
            Some(value) => usize::from(value.encoded_len()),
            None => 0,
        };
        let prefix = lead_len + section.prefix_len();
        let header = frame::Header::for_payload(kind, prefix + section.lines().len())
            .map_err(conn::Error::Parse)?;
        frame::Prefix::try_encode(&(&header, lead, section), header.header_len + prefix)
    }
}

impl frame::Wire for (&frame::Header, Option<varint::VarInt>, &qpack::Section) {
    fn encode<W: Sink>(&self, output: &mut W) -> Result<(), W::Error> {
        let (header, lead, section) = self;
        header.encode(output)?;
        if let Some(value) = lead {
            output.write_slice(value.pack().as_ref())?;
        }
        section.try_prefix(output)
    }
}
