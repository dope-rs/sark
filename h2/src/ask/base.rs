use sark::reply;

/// what all requests to one peer share: its scheme and its name in the code of a block, and the path before their own
#[derive(Clone, Debug)]
pub struct Base {
    pub(super) front: Vec<u8>,
    pub(super) path: String,
}

/// `:scheme http`, the row of `https` stands behind it
const SCHEME: u8 = 0x80 | 6;
/// `:authority`, its value in letters and in no table
const PEER: u8 = 1;

/// a text in the code of a block: its size, then its letters
pub(super) fn text(sheet: &mut reply::Sheet<'_>, parts: [&[u8]; 2]) {
    use sark::pack::Integer;
    let size = parts[0].len() + parts[1].len();
    let (bytes, count) = Integer::spell(7, 0, size as u64);
    sheet.run((&bytes[..count], (parts[0], parts[1])));
}

impl Base {
    /// `path` stands in front of the path of every request
    pub fn new(is_tls: bool, host: &str, path: &str) -> Self {
        let mut front = reply::Sheet::default();
        front.run([SCHEME + u8::from(is_tls), PEER]);
        text(&mut front, [host.as_bytes(), b""]);
        Self {
            front: front.into(),
            path: path.into(),
        }
    }
}
