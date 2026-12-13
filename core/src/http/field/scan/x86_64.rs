use core::arch::x86_64::*;
use core::num::NonZero;

pub(super) enum Lane {}

impl Lane {
    #[target_feature(enable = "sse2")]
    pub(super) fn first<const CLASS: u8, const WIDTH: usize>(bytes: &[u8; WIDTH]) -> Option<usize> {
        let keep = u16::MAX >> (16 - WIDTH);
        offset((_mm_movemask_epi8(classify::<CLASS, WIDTH>(bytes)) as u16) & keep)
    }

    #[target_feature(enable = "sse2")]
    pub(super) fn next<const CLASS: u8>(bytes: &[u8; 16], at: usize) -> Option<usize> {
        let keep = (u16::MAX << at) << 1;
        offset((_mm_movemask_epi8(classify::<CLASS, 16>(bytes)) as u16) & keep)
    }

    #[target_feature(enable = "sse2")]
    pub(super) fn group<const CLASS: u8>(group: &[[u8; 16]; 4]) -> Option<usize> {
        let masks = group.each_ref().map(|bytes| classify::<CLASS, 16>(bytes));
        let [a, b, c, d] = masks;
        if _mm_movemask_epi8(_mm_or_si128(_mm_or_si128(a, b), _mm_or_si128(c, d))) != 0 {
            super::first(
                masks
                    .into_iter()
                    .map(|mask| offset(_mm_movemask_epi8(mask) as u16)),
            )
        } else {
            None
        }
    }
}

fn offset(bits: u16) -> Option<usize> {
    NonZero::new(bits).map(|n| n.trailing_zeros() as usize)
}

#[target_feature(enable = "sse2")]
fn classify<const CLASS: u8, const WIDTH: usize>(bytes: &[u8; WIDTH]) -> __m128i {
    const {
        assert!(WIDTH == 8 || WIDTH == 16);
    }
    let words = bytes.as_chunks::<8>().0;
    let high = if WIDTH == 16 {
        i64::from_le_bytes(words[1])
    } else {
        0
    };
    let lane = _mm_set_epi64x(high, i64::from_le_bytes(words[0]));
    if CLASS == super::NAME {
        _mm_xor_si128(valid_mask(lane), _mm_set1_epi8(-1))
    } else if CLASS == super::VALUE {
        let ctl = _mm_cmpeq_epi8(_mm_min_epu8(lane, _mm_set1_epi8(0x1f)), lane);
        _mm_or_si128(
            _mm_andnot_si128(lane_eq(lane, b'\t'), ctl),
            lane_eq(lane, 0x7f),
        )
    } else if CLASS == super::DIGITS {
        _mm_xor_si128(in_range(lane, b'0', b'9'), _mm_set1_epi8(-1))
    } else {
        let lower = _mm_or_si128(lane, _mm_set1_epi8(32));
        let alpha = in_range(lower, b'a', b'z');
        let common = _mm_or_si128(
            _mm_or_si128(lane_eq(lane, b'!'), lane_eq(lane, b'$')),
            _mm_or_si128(
                lane_eq(lane, b'='),
                _mm_or_si128(lane_eq(lane, b'_'), lane_eq(lane, b'~')),
            ),
        );
        let extra = if CLASS == super::REGISTERED {
            _mm_or_si128(
                in_range(lane, b'0', b'9'),
                _mm_or_si128(in_range(lane, b'&', b'.'), lane_eq(lane, b';')),
            )
        } else {
            let path = _mm_or_si128(in_range(lane, b'&', b';'), lane_eq(lane, b'@'));
            if CLASS == super::COMPONENT {
                _mm_or_si128(
                    _mm_andnot_si128(lane_eq(lane, b'&'), path),
                    lane_eq(lane, b'?'),
                )
            } else if CLASS == super::QUERY {
                _mm_or_si128(path, lane_eq(lane, b'?'))
            } else {
                path
            }
        };
        let good = _mm_or_si128(alpha, _mm_or_si128(common, extra));
        _mm_xor_si128(good, _mm_set1_epi8(-1))
    }
}

#[target_feature(enable = "sse2")]
fn lane_eq(chunk: __m128i, byte: u8) -> __m128i {
    _mm_cmpeq_epi8(chunk, _mm_set1_epi8(byte as i8))
}

#[target_feature(enable = "sse2")]
fn in_range(chunk: __m128i, lo: u8, hi: u8) -> __m128i {
    _mm_cmpgt_epi8(
        _mm_add_epi8(chunk, _mm_set1_epi8((127 - hi) as i8)),
        _mm_set1_epi8((126 - (hi - lo)) as i8),
    )
}

#[target_feature(enable = "sse2")]
fn valid_mask(chunk: __m128i) -> __m128i {
    let alnum = _mm_or_si128(
        _mm_or_si128(in_range(chunk, b'A', b'Z'), in_range(chunk, b'a', b'z')),
        in_range(chunk, b'0', b'9'),
    );
    let punct = _mm_or_si128(
        _mm_or_si128(
            _mm_or_si128(
                _mm_or_si128(lane_eq(chunk, b'!'), lane_eq(chunk, b'#')),
                _mm_or_si128(lane_eq(chunk, b'$'), lane_eq(chunk, b'%')),
            ),
            _mm_or_si128(
                _mm_or_si128(lane_eq(chunk, b'&'), lane_eq(chunk, b'\'')),
                _mm_or_si128(lane_eq(chunk, b'*'), lane_eq(chunk, b'+')),
            ),
        ),
        _mm_or_si128(
            _mm_or_si128(
                _mm_or_si128(lane_eq(chunk, b'-'), lane_eq(chunk, b'.')),
                _mm_or_si128(lane_eq(chunk, b'^'), lane_eq(chunk, b'_')),
            ),
            _mm_or_si128(
                lane_eq(chunk, b'`'),
                _mm_or_si128(lane_eq(chunk, b'|'), lane_eq(chunk, b'~')),
            ),
        ),
    );
    _mm_or_si128(alnum, punct)
}
