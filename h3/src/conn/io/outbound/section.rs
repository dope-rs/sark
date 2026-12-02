use dope_quic::wire::varint;
use o3::buffer::write::Sink;
use sark_core::manifold::stream::Boundary;
use sark_http::{field, payload::response::Method};

use crate::{
    conn,
    conn::io::write::{Entry, budget},
    frame,
    qpack::encoder,
    stream,
};

pub(in crate::conn) struct Section<'q, 'd> {
    pub(super) target: stream::Target,
    pub(super) entry: Entry<'d>,
    pub(super) qpack: encoder::Commit<'q>,
}

impl<'q, 'd> Section<'q, 'd> {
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
        boundary: Boundary,
    ) -> Result<(Self, Option<Method>), conn::Error> {
        let prepared = encoder::Prepared::prepare(
            encoder,
            target.stream_id().get(),
            source,
            encoder::Peer::new(peer, ()),
        )
        .map_err(conn::Error::Encode)?;
        let (fields, peer) = Self::prepared(target, kind, lead, prepared, boundary)?;
        let ((), method) = peer.into_parts();
        Ok((fields, method))
    }

    pub(in crate::conn) fn prepared<C>(
        target: stream::Target,
        kind: varint::VarInt,
        lead: Option<varint::VarInt>,
        prepared: encoder::Prepared<'q, C>,
        boundary: Boundary,
    ) -> Result<(Self, C), conn::Error> {
        let (section, mut qpack, identity) = prepared.into_parts();
        let prefix = Self::encode_prefix(&section, kind, lead);
        let mut prefix = match prefix {
            Ok(prefix) => prefix,
            Err(error) => {
                qpack.discard_vec(section.into_lines());
                return Err(error);
            }
        };
        let lines = section.into_lines();
        let entry = if let frame::Prefix::Inline(bytes) = &mut prefix
            && bytes.write_slice(&lines).is_ok()
        {
            qpack.recycle(lines);
            Entry::single(budget::WriteClass::Regular, prefix, boundary)
        } else {
            Entry::frame(budget::WriteClass::Regular, prefix, lines, boundary)
        };
        Ok((
            Self {
                target,
                entry,
                qpack,
            },
            identity,
        ))
    }
    fn encode_prefix(
        section: &crate::qpack::Section,
        kind: varint::VarInt,
        lead: Option<varint::VarInt>,
    ) -> Result<frame::Prefix, conn::Error> {
        let lead_len = match lead {
            Some(value) => usize::from(value.encoded_len()),
            None => 0,
        };
        let fields = section.encoded_len();
        let len = lead_len
            .checked_add(fields)
            .ok_or(conn::Error::SectionLength {
                leading: lead_len,
                fields,
            })?;
        let fields = fields - section.lines().len();
        let head_len = lead_len
            .checked_add(fields)
            .ok_or(conn::Error::SectionPrefix {
                leading: lead_len,
                fields,
            })?;
        let header = frame::Header::for_payload(kind, len).map_err(conn::Error::Parse)?;
        let cap = header
            .header_len
            .checked_add(head_len)
            .ok_or(conn::Error::PrefixOverflow {
                len: header.header_len,
                additional: head_len,
            })?;
        let mut prefix = frame::Prefix::new(cap);
        match &mut prefix {
            frame::Prefix::Inline(bytes) => {
                let mut output = bytes.fit(cap);
                let mut writer = o3::buffer::write::raw::Slice::new(output.as_mut());
                Self::write_prefix(section, &header, lead, &mut writer)
                    .map_err(|error| conn::Error::prefix_write(cap, error))?;
                writer.try_complete().map_err(conn::Error::prefix_length)?;
                output.commit();
            }
            frame::Prefix::Owned(bytes) => {
                let mut writer = o3::buffer::write::Reserved::try_exact(bytes, cap)
                    .map_err(|error| conn::Error::Prefix {
                        required: cap,
                        error,
                    })?
                    .into_staged();
                Self::write_prefix(section, &header, lead, &mut writer)
                    .map_err(|error| conn::Error::prefix_write(cap, error))?;
                writer
                    .try_complete()
                    .map_err(conn::Error::prefix_length)?
                    .commit();
            }
        }
        Ok(prefix)
    }

    fn write_prefix<W: Sink>(
        section: &crate::qpack::Section,
        header: &frame::Header,
        lead: Option<varint::VarInt>,
        output: &mut W,
    ) -> Result<(), W::Error> {
        header.encode(output)?;
        if let Some(value) = lead {
            output.write_slice(value.pack().as_ref())?;
        }
        section.try_prefix(output)
    }
}
