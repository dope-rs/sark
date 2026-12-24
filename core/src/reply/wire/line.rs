use crate::{head, reply};
use o3::data::bytes::write;

/// a line that never changes, name and value spelled for each wire
#[derive(Debug)]
pub struct Line {
    lines: [write::Fixed<64>; 3],
    pub keep: write::Fixed<64>,
    pub weight: u16,
}

impl Line {
    pub const fn new(name: head::Name, value: &str) -> Self {
        assert!(!name.is_link(), "sark writes this header itself");
        use crate::reply::wire::weight;
        let (name, value) = (name.as_str(), value.as_bytes());
        Self {
            lines: [
                reply::Wire::One.line(name, value),
                reply::Wire::Two.line(name, value),
                reply::Wire::Three.line(name, value),
            ],
            keep: reply::Wire::Two.keep(name, value),
            weight: weight(name, value),
        }
    }

    /// name and value as this wire wants them
    #[inline(always)]
    pub const fn on(&self, wire: reply::Wire) -> &write::Fixed<64> {
        &self.lines[wire as usize]
    }
}
