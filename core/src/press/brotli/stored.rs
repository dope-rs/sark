use crate::reply;
use o3::data::bytes::write;

pub(super) const END: u8 = 3;

/// a text as it is, in the format's own frame
pub(crate) struct Stored<'a>(pub(in crate::press) &'a [u8]);

pub(super) const fn front(size: u32, first: u32) -> [u8; 3] {
    const RAW: u32 = 1 << 16;
    let [a, b, c, _] = ((RAW | (size - 1)) << (3 + first)).to_le_bytes();
    [a, b, c]
}

impl Stored<'_> {
    pub(in crate::press) fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) {
        const BLOCK: usize = 1 << 16;
        out.run(head);
        let mut first = 1;
        for block in self.0.chunks(BLOCK) {
            out.run((front(block.len() as u32, first), block));
            first = 0;
        }
        out.run([END << first]);
    }
}
