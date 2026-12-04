use sark_core::manifold::stream::Section;
use sark_http::field::metadata::block;

mod input;

pub(crate) use input::Input;

pub(crate) const fn kind(section: Section) -> block::Kind {
    match section {
        Section::Initial => block::Kind::Initial,
        Section::Trailing => block::Kind::Trailers,
    }
}
