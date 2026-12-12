use core::arch::x86_64::*;
use core::num::NonZero;

#[derive(Clone, Copy)]
pub(super) struct Lane(__m128i);

impl Lane {
    pub(super) fn new<const CLASS: u8, const WIDTH: usize>(bytes: &[u8; WIDTH]) -> Self {
        const {
            assert!(WIDTH == 8 || WIDTH == 16);
        }
        // SAFETY: SSE2 and the unaligned load width are admitted at compile time.
        let lane = unsafe {
            if WIDTH == 16 {
                _mm_loadu_si128(bytes.as_ptr().cast())
            } else {
                _mm_loadl_epi64(bytes.as_ptr().cast())
            }
        };
        Self::classify::<CLASS>(lane)
    }

    fn classify<const CLASS: u8>(lane: __m128i) -> Self {
        // SAFETY: the selected target supports SSE2.
        unsafe {
            let eq = |byte: u8| _mm_cmpeq_epi8(lane, _mm_set1_epi8(byte as i8));
            let in_range = |data: __m128i, lo: u8, hi: u8| {
                _mm_cmpgt_epi8(
                    _mm_add_epi8(data, _mm_set1_epi8((127 - hi) as i8)),
                    _mm_set1_epi8((126 - (hi - lo)) as i8),
                )
            };
            let bad = if CLASS == super::NAME {
                _mm_xor_si128(valid_mask(lane), _mm_set1_epi8(-1))
            } else if CLASS == super::VALUE {
                let ctl = _mm_cmpeq_epi8(_mm_min_epu8(lane, _mm_set1_epi8(0x1f)), lane);
                _mm_or_si128(_mm_andnot_si128(eq(b'\t'), ctl), eq(0x7f))
            } else if CLASS == super::DIGITS {
                _mm_xor_si128(in_range(lane, b'0', b'9'), _mm_set1_epi8(-1))
            } else {
                let lower = _mm_or_si128(lane, _mm_set1_epi8(32));
                let alpha = in_range(lower, b'a', b'z');
                let common = _mm_or_si128(
                    _mm_or_si128(eq(b'!'), eq(b'$')),
                    _mm_or_si128(eq(b'='), _mm_or_si128(eq(b'_'), eq(b'~'))),
                );
                let extra = if CLASS == super::REGISTERED {
                    _mm_or_si128(
                        in_range(lane, b'0', b'9'),
                        _mm_or_si128(in_range(lane, b'&', b'.'), eq(b';')),
                    )
                } else {
                    let path = _mm_or_si128(in_range(lane, b'&', b';'), eq(b'@'));
                    if CLASS == super::COMPONENT {
                        _mm_or_si128(_mm_andnot_si128(eq(b'&'), path), eq(b'?'))
                    } else if CLASS == super::QUERY {
                        _mm_or_si128(path, eq(b'?'))
                    } else {
                        path
                    }
                };
                let good = _mm_or_si128(alpha, _mm_or_si128(common, extra));
                _mm_xor_si128(good, _mm_set1_epi8(-1))
            };
            Self(bad)
        }
    }

    pub(super) fn group<const CLASS: u8>(group: &[[u8; 16]; 4]) -> Option<usize> {
        let masks = group.each_ref().map(Self::new::<CLASS, 16>);
        let [a, b, c, d] = masks;
        // SAFETY: SSE2 is admitted by the selected target.
        let present = unsafe {
            _mm_movemask_epi8(_mm_or_si128(_mm_or_si128(a.0, b.0), _mm_or_si128(c.0, d.0))) != 0
        };
        if present { super::first(masks) } else { None }
    }
    fn bits(self) -> u16 {
        // SAFETY: SSE2 is admitted by the selected target.
        unsafe { _mm_movemask_epi8(self.0) as u16 }
    }

    pub(super) fn first<const WIDTH: usize>(self) -> Option<usize> {
        let bits = self.bits() & (u16::MAX >> (16 - WIDTH));
        NonZero::new(bits).map(|n| n.trailing_zeros() as usize)
    }

    pub(super) fn next<const CLASS: u8>(bytes: &[u8; 16], at: usize) -> Option<usize> {
        let mask = Self::new::<CLASS, 16>(bytes);
        let bits = mask.bits() & ((u16::MAX << at) << 1);
        NonZero::new(bits).map(|n| n.trailing_zeros() as usize)
    }
}

#[target_feature(enable = "sse2")]
fn lane_eq(chunk: __m128i, byte: u8) -> __m128i {
    _mm_cmpeq_epi8(chunk, _mm_set1_epi8(byte as i8))
}

#[target_feature(enable = "sse2")]
fn in_range(chunk: __m128i, lo: u8, hi: u8) -> __m128i {
    let clamped = _mm_min_epu8(
        _mm_max_epu8(chunk, _mm_set1_epi8(lo as i8)),
        _mm_set1_epi8(hi as i8),
    );
    _mm_cmpeq_epi8(chunk, clamped)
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
