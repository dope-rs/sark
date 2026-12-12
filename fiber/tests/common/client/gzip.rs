pub const DECODED: &[u8] = b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\x03\x4b\x49\x4d\xce\x4f\x49\x4d\x01\x00\xf6\x9a\xf0\x1a\x07\x00\x00\x00";
pub const X: &[u8] =
    b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\x03\xab\x00\x00\x83\x16\xdc\x8c\x01\x00\x00\x00";
pub const EMPTY: &[u8] =
    b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\x03\x03\x00\x00\x00\x00\x00\x00\x00\x00\x00";
pub const REPEATED: &[u8] = b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\x03\xed\xc1\x01\x0d\x00\x00\x00\xc2\xa0\xda\x8f\x6f\x0f\x07\x14\x00\x00\x00\xf0\x6e\xc1\x77\x10\x3e\x00\x10\x00\x00";

/// A fixed gzip member expanding to one MiB of 'x' bytes.
pub const BOMB: [&[u8]; 3] = [
    b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\x03\xed\xc1\x31\x01\x00\x00\x00\xc2\xa0\xda\x8b\x6f\x08\x5f\xa0",
    &[0; 1016],
    b"\x3e\x03\x32\x9c\x3b\x15\x00\x00\x10\x00",
];

/// Stored DEFLATE blocks keep the wire large enough to cross receive segments.
pub struct Fragmented(Vec<u8>);

impl Fragmented {
    pub const PLAIN: usize = 512 * 1024;
    pub const CRC: u32 = 0xd743_a794;
    const BLOCK: usize = u16::MAX as usize;
    pub const WIRE: usize = 18 + Self::PLAIN + 5 * Self::PLAIN.div_ceil(Self::BLOCK);

    pub fn bytes(&mut self, corrupt: bool) -> &[u8] {
        self.0[Self::WIRE - 8] = Self::CRC as u8 ^ u8::from(corrupt);
        &self.0
    }
}

impl Default for Fragmented {
    fn default() -> Self {
        let mut bytes = Vec::with_capacity(Self::WIRE);
        bytes.extend_from_slice(&DECODED[..10]);
        for start in (0..Self::PLAIN).step_by(Self::BLOCK) {
            let end = Self::PLAIN.min(start + Self::BLOCK);
            let len = (end - start) as u16;
            bytes.push(u8::from(end == Self::PLAIN));
            bytes.extend_from_slice(&len.to_le_bytes());
            bytes.extend_from_slice(&(!len).to_le_bytes());
            bytes.extend((start..end).map(|index| index as u8));
        }
        bytes.extend_from_slice(&Self::CRC.to_le_bytes());
        bytes.extend_from_slice(&(Self::PLAIN as u32).to_le_bytes());
        Self(bytes)
    }
}
