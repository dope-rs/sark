use crate::json::doc::row;

const WIDTH: usize = 64;

#[inline(always)]
fn is_usual(text: &[u8], from: usize, len: usize) -> bool {
    let Some(block) = text.get(from..).and_then(<[u8]>::first_chunk::<WIDTH>) else {
        return false;
    };
    use o3::data::bytes::scan::{Class, DIGIT};
    let odd = Class::<{ DIGIT }, true>::block(block);
    let is_minus = block[0] == b'-';
    let first = usize::from(is_minus);
    let marks = (odd & !u64::MAX.unbounded_shl(len as u32)) >> first;
    let count = len - first;
    let point = marks.trailing_zeros() as usize;
    let is_point = block[(first + point) % WIDTH] == b'.' && point + 1 != count;
    let is_zero = block[first] == b'0' && odd >> first >> 1 & 1 == 0;
    let is_one = marks & marks.wrapping_sub(1) == 0;
    is_one & (is_point | (marks == 0)) & !is_zero & (point != 0) & (count.wrapping_sub(1) < 56)
}

pub(super) fn is_valid(text: &[u8], rows: &[row::Row], picks: &[u32]) -> bool {
    for &at in picks {
        let Some(row) = rows.get(at as usize) else {
            return false;
        };
        use o3::data::bytes::json::End;
        let (from, len) = (row.from(), row.len());
        if !is_usual(text, from, len) && End::number(text, from).map(End::get) != Ok(from + len) {
            return false;
        }
    }
    true
}
