use crate::{
    conn,
    frame::{self, layout, numbers},
    stream,
};
use sark_core::http::field::metadata::block;
use sark_core::manifold::stream::Section;

mod input;

pub(crate) use input::Input;

pub(crate) const fn kind(section: Section) -> block::Kind {
    match section {
        Section::Initial => block::Kind::Initial,
        Section::Trailing => block::Kind::Trailers,
    }
}

pub(in crate::conn) fn continuation(
    header: layout::Header,
    stream: stream::Nonzero,
) -> Result<Option<frame::Block>, conn::Continuation> {
    use numbers::Type;

    let id = stream.get();

    if header.kind != Type::Continuation {
        return Err(conn::Continuation::Type(header.kind as u8));
    }
    if header.stream_id != id {
        return Err(conn::Continuation::Stream {
            expected: id,
            actual: header.stream_id,
        });
    }
    let len = header.length.into_usize();
    let chain = frame::Block::from_flags(header.flags);
    match (len, chain) {
        (0, frame::Block::More) => Err(conn::Continuation::Empty(header.stream_id)),
        (0, frame::Block::End) => Ok(None),
        (_, chain) => Ok(Some(chain)),
    }
}
