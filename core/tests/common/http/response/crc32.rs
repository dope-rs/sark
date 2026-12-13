use sark_core::http::payload::crc32::Hasher;

/// IEEE CRC32 reference values independently calculated with zlib for this byte stream.
pub const VECTORS: [(usize, u32); 22] = [
    (0, 0x0000_0000),
    (1, 0xb104_8354),
    (7, 0x48e2_305c),
    (8, 0x5d2f_9342),
    (15, 0xcf1c_590a),
    (16, 0xea15_3110),
    (17, 0xfc5c_f73d),
    (31, 0xd4af_abed),
    (32, 0xbf0b_a4cd),
    (63, 0x5c1a_2b12),
    (64, 0xdf33_9f98),
    (65, 0x39d3_ea2d),
    (127, 0x4701_3927),
    (128, 0xff47_0139),
    (129, 0x0346_cf7d),
    (255, 0xb2bb_caa6),
    (256, 0x88b5_8b5c),
    (257, 0xd351_2b00),
    (511, 0xefb8_1de8),
    (512, 0x198c_e41c),
    (513, 0xa51c_53ff),
    (4096, 0xbcd1_100a),
];

pub trait Crc {
    fn crc32(&self) -> u32;
}

impl Crc for [u8] {
    fn crc32(&self) -> u32 {
        let mut state = Hasher::new();
        state.update(self);
        state.finalize()
    }
}
