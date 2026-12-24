use crate::{head, reply};
use o3::data::bytes::write;

/// a line that never changes, name and value spelled for each wire
#[derive(Debug)]
pub struct Line {
    lines: [write::Fixed<160>; 3],
    /// on HTTP/2 as the table of a peer takes it in
    pub keep: write::Fixed<160>,
    /// what it takes there, RFC 7541 4.1
    pub weight: u16,
}

impl Line {
    pub const fn new(name: head::Name, value: &str) -> Self {
        assert!(!name.is_link(), "sark writes this header itself");
        let (name, value) = (name.as_str(), value.as_bytes());
        Self {
            lines: [
                reply::Wire::One.line(name, value),
                reply::Wire::Two.line(name, value),
                reply::Wire::Three.line(name, value),
            ],
            keep: reply::Wire::keep(name, value),
            weight: (32 + name.len() + value.len()) as u16,
        }
    }

    /// name and value as this wire wants them
    #[inline(always)]
    pub const fn on(&self, wire: reply::Wire) -> &write::Fixed<160> {
        &self.lines[wire as usize]
    }
}
