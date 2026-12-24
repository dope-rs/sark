use crate::{head, reply};
use o3::data::bytes::write;

/// the name of a header, spelled for each wire when it is compiled
#[derive(Debug)]
pub struct Field([write::Fixed<144>; 3]);

impl Field {
    pub const fn new(name: head::Name) -> Self {
        let text = name.as_str();
        let [two, three] = if name.is_link() {
            [write::Fixed::BLANK; 2]
        } else {
            [reply::Wire::Two.name(text), reply::Wire::Three.name(text)]
        };
        Self([reply::Wire::One.name(text), two, three])
    }

    #[inline(always)]
    pub(super) const fn on(&self, wire: reply::Wire) -> &write::Fixed<144> {
        &self.0[wire as usize]
    }
}
