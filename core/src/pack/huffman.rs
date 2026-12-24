use crate::pack;

pub enum Huffman {}

const WIDTH: u32 = 12;
const EOS: usize = 256;
const MARKS: u32 = 6;
const COUNT: u32 = 11;
const TEXT: u32 = 17;

const BITS: [u8; 257] = [
    13, 23, 28, 28, 28, 28, 28, 28, 28, 24, 30, 28, 28, 30, 28, 28, 28, 28, 28, 28, 28, 28, 30, 28,
    28, 28, 28, 28, 28, 28, 28, 28, 6, 10, 10, 12, 13, 6, 8, 11, 10, 10, 8, 11, 8, 6, 6, 6, 5, 5,
    5, 6, 6, 6, 6, 6, 6, 6, 7, 8, 15, 6, 12, 10, 13, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7,
    7, 7, 7, 7, 7, 7, 7, 7, 8, 7, 8, 13, 19, 13, 14, 6, 15, 5, 6, 5, 6, 5, 6, 6, 6, 5, 7, 7, 6, 6,
    6, 5, 6, 7, 6, 5, 5, 6, 7, 7, 7, 7, 7, 15, 11, 14, 13, 28, 20, 22, 20, 20, 22, 22, 22, 23, 22,
    23, 23, 23, 23, 23, 24, 23, 24, 24, 22, 23, 24, 23, 23, 23, 23, 21, 22, 23, 22, 23, 23, 24, 22,
    21, 20, 22, 22, 23, 23, 21, 23, 22, 22, 24, 21, 22, 23, 23, 21, 21, 22, 21, 23, 22, 23, 23, 20,
    22, 22, 22, 23, 22, 22, 23, 26, 26, 20, 19, 22, 23, 22, 25, 26, 26, 26, 27, 27, 26, 24, 25, 19,
    21, 26, 27, 27, 26, 27, 24, 21, 21, 26, 26, 28, 27, 27, 27, 20, 24, 20, 21, 22, 21, 21, 23, 22,
    22, 25, 25, 24, 24, 26, 23, 26, 27, 26, 26, 27, 27, 27, 27, 27, 28, 27, 27, 27, 27, 27, 26, 30,
];

#[derive(Clone, Copy)]
struct Code {
    first: u32,
    from: u16,
}

struct Book {
    order: [u16; 257],
    codes: [Code; 31],
}

const BOOK: Book = {
    let mut book = Book {
        order: [0; 257],
        codes: [Code { first: 0, from: 0 }; 31],
    };
    let mut first = 0u32;
    let mut from = 0;
    let mut width = 1;
    while width <= 30 {
        first <<= 1;
        book.codes[width] = Code {
            first,
            from: from as u16,
        };
        let mut symbol = 0;
        while symbol < BITS.len() {
            if BITS[symbol] as usize == width {
                book.order[from] = symbol as u16;
                from += 1;
                first += 1;
            }
            symbol += 1;
        }
        width += 1;
    }
    assert!(from == BITS.len());
    book
};

const _: () = assert!(
    (4 * pack::Marks::UNSEEN.bits() as u32) << MARKS < 8 << COUNT,
    "the marks of four looks end below the count"
);

const fn entry(width: u32, count: u32, marks: pack::Marks, text: u32) -> u32 {
    assert!(
        text >> (u32::BITS - TEXT) == 0,
        "a short code is a small letter"
    );
    width | (marks.bits() as u32) << MARKS | (8 * count) << COUNT | text << TEXT
}

static TABLE: [u32; 1 << WIDTH] = {
    let mut table = [0; 1 << WIDTH];
    let mut at = 0;
    while at < table.len() {
        let bits = (at as u64) << (64 - WIDTH);
        let (one, width) = Huffman::symbol(bits);
        if width <= WIDTH {
            let first = pack::Marks::of(one as u8);
            let (two, more) = Huffman::symbol(bits << width);
            table[at] = if width + more <= WIDTH {
                let marks = first.with(pack::Marks::of(two as u8));
                entry(width + more, 2, marks, (one as u32) << 8 | two as u32)
            } else {
                entry(width, 1, first, one as u32)
            };
        }
        at += 1;
    }
    table
};

#[cold]
#[inline(never)]
fn rare(coded: pack::Coded<'_>, from: usize) -> Option<(u8, u32)> {
    let (found, width) = Huffman::symbol(coded.bits(from));
    (usize::from(found) != EOS).then_some((found as u8, width))
}

impl Huffman {
    /// the letter whose code stands in front, and how many bits that takes
    pub(crate) const fn symbol(bits: u64) -> (u16, u32) {
        let mut width = 5;
        while width < 30 {
            let code = (bits >> (64 - width)) as u32;
            let next = BOOK.codes[width as usize + 1].first >> 1;
            if code < next {
                break;
            }
            width += 1;
        }
        let row = BOOK.codes[width as usize];
        let code = (bits >> (64 - width)) as u32;
        (
            BOOK.order[(row.from as u32 + (code - row.first)) as usize],
            width,
        )
    }

    pub const fn room(size: usize) -> usize {
        2 * size + 24
    }

    pub const fn code<const N: usize>(text: &[u8]) -> Option<([u8; N], usize)> {
        let mut out = [0; N];
        let mut end = 0;
        let mut next = 0;
        while next < text.len() {
            let symbol = text[next] as u16;
            let width = BITS[symbol as usize] as usize;
            let Code { first, from } = BOOK.codes[width];
            let mut rank = 0;
            while BOOK.order[from as usize + rank] != symbol {
                rank += 1;
            }
            let bits = first + rank as u32;
            let mut left = width;
            while left != 0 {
                if end == 8 * N {
                    return None;
                }
                left -= 1;
                out[end / 8] |= ((bits >> left & 1) as u8) << (7 - end % 8);
                end += 1;
            }
            next += 1;
        }
        Some((out, end))
    }

    #[inline(always)]
    pub fn decode(
        coded: pack::Coded<'_>,
        mut from: usize,
        out: &mut [u8],
    ) -> Option<Result<(usize, pack::Marks), pack::Full>> {
        let end = coded.end();
        let (mut at, mut marks) = (0, 0);
        loop {
            let place = out.get_mut(at..).and_then(<[u8]>::first_chunk_mut::<8>);
            let Some(place) = place else {
                return Some(Err(pack::Full));
            };
            let mut bits = coded.bits(from);
            let (mut text, mut sum, mut last) = (0u64, 0u32, 0u32);
            for _ in 0..4 {
                last = TABLE[(bits >> (64 - WIDTH)) as usize];
                bits <<= last & 63;
                text = text << (last >> COUNT & 63) | u64::from(last >> TEXT);
                sum += last & ((1 << TEXT) - 1);
                marks |= last;
            }
            let count = sum >> (COUNT + 3);
            *place = text.wrapping_shl((8 * count).wrapping_neg()).to_be_bytes();
            from += (sum & 63) as usize;
            at += count as usize;
            if from + 8 > end && bits >> 56 == 0xff {
                break;
            }
            if last == 0 {
                let (found, width) = rare(coded, from)?;
                let Some(place) = out.get_mut(at) else {
                    return Some(Err(pack::Full));
                };
                *place = found;
                marks |= u32::from(pack::Marks::of(found).bits()) << MARKS;
                from += width as usize;
                at += 1;
            }
        }
        (from <= end).then(|| Ok((at, pack::Marks::new((marks >> MARKS) as u8))))
    }
}
