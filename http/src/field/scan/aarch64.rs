use core::arch::aarch64::*;
use core::num::NonZero;

pub(super) enum Lane {}

impl Lane {
    #[target_feature(enable = "neon")]
    pub(super) fn first<const CLASS: u8, const WIDTH: usize>(bytes: &[u8; WIDTH]) -> Option<usize> {
        let keep = u64::MAX >> ((16 - WIDTH) * 4);
        offset(bits(classify::<CLASS, WIDTH>(bytes)) & keep)
    }

    #[target_feature(enable = "neon")]
    pub(super) fn next<const CLASS: u8>(bytes: &[u8; 16], at: usize) -> Option<usize> {
        let keep = (u64::MAX << (at * 4)) << 4;
        offset(bits(classify::<CLASS, 16>(bytes)) & keep)
    }

    #[target_feature(enable = "neon")]
    pub(super) fn group<const CLASS: u8>(group: &[[u8; 16]; 4]) -> Option<usize> {
        let masks = group.each_ref().map(|bytes| classify::<CLASS, 16>(bytes));
        let [a, b, c, d] = masks;
        if vmaxvq_u8(vorrq_u8(vorrq_u8(a, b), vorrq_u8(c, d))) != 0 {
            super::first(masks.into_iter().map(|mask| offset(bits(mask))))
        } else {
            None
        }
    }
}

fn offset(bits: u64) -> Option<usize> {
    NonZero::new(bits).map(|n| (n.trailing_zeros() >> 2) as usize)
}

#[target_feature(enable = "neon")]
fn classify<const CLASS: u8, const WIDTH: usize>(bytes: &[u8; WIDTH]) -> uint8x16_t {
    let lane = load(bytes);
    let nibbles = const {
        let mut table = [0; 16];
        let mut i = 0;
        while i < 128 {
            table[i & 15] |= ((super::CLASSES[i] & CLASS != 0) as u8) << (i >> 4);
            i += 1;
        }
        table
    };
    if CLASS == super::NAME {
        vmvnq_u8(valid_mask(lane))
    } else if CLASS == super::VALUE {
        let ctl = vcleq_u8(lane, vdupq_n_u8(0x1f));
        let tab = vceqq_u8(lane, vdupq_n_u8(b'\t'));
        vorrq_u8(vbicq_u8(ctl, tab), vceqq_u8(lane, vdupq_n_u8(0x7f)))
    } else if CLASS != super::DIGITS {
        let lo = vqtbl1q_u8(load(&nibbles), vandq_u8(lane, vdupq_n_u8(15)));
        let hi = vqtbl1q_u8(
            load(&[1, 2, 4, 8, 16, 32, 64, 128, 0, 0, 0, 0, 0, 0, 0, 0]),
            vshrq_n_u8::<4>(lane),
        );
        vmvnq_u8(vtstq_u8(lo, hi))
    } else {
        vcgtq_u8(vsubq_u8(lane, vdupq_n_u8(b'0')), vdupq_n_u8(9))
    }
}

#[target_feature(enable = "neon")]
fn bits(mask: uint8x16_t) -> u64 {
    let bits = u128::from_le(vreinterpretq_p128_u8(mask));
    let pairs = vshrn_n_u16::<4>(vreinterpretq_u16_u8(vector(bits)));
    vget_lane_u64::<0>(vreinterpret_u64_u8(pairs))
}

#[target_feature(enable = "neon")]
fn load<const WIDTH: usize>(bytes: &[u8; WIDTH]) -> uint8x16_t {
    const { assert!(WIDTH == 8 || WIDTH == 16) };
    let bits = if WIDTH == 16 {
        u128::from_ne_bytes(bytes.as_chunks::<16>().0[0])
    } else {
        u128::from(u64::from_ne_bytes(bytes.as_chunks::<8>().0[0]))
    };
    vector(bits)
}

#[target_feature(enable = "neon")]
fn vector(bits: u128) -> uint8x16_t {
    vcombine_u8(vcreate_u8(bits as u64), vcreate_u8((bits >> 64) as u64))
}

#[target_feature(enable = "neon")]
fn valid_mask(chunk: uint8x16_t) -> uint8x16_t {
    let upper = vandq_u8(
        vcgeq_u8(chunk, vdupq_n_u8(b'A')),
        vcleq_u8(chunk, vdupq_n_u8(b'Z')),
    );
    let lower = vandq_u8(
        vcgeq_u8(chunk, vdupq_n_u8(b'a')),
        vcleq_u8(chunk, vdupq_n_u8(b'z')),
    );
    let digit = vandq_u8(
        vcgeq_u8(chunk, vdupq_n_u8(b'0')),
        vcleq_u8(chunk, vdupq_n_u8(b'9')),
    );
    let alnum = vorrq_u8(vorrq_u8(upper, lower), digit);
    let punct = vorrq_u8(
        vorrq_u8(
            vorrq_u8(
                vceqq_u8(chunk, vdupq_n_u8(b'!')),
                vceqq_u8(chunk, vdupq_n_u8(b'#')),
            ),
            vorrq_u8(
                vceqq_u8(chunk, vdupq_n_u8(b'$')),
                vceqq_u8(chunk, vdupq_n_u8(b'%')),
            ),
        ),
        vorrq_u8(
            vorrq_u8(
                vorrq_u8(
                    vceqq_u8(chunk, vdupq_n_u8(b'&')),
                    vceqq_u8(chunk, vdupq_n_u8(b'\'')),
                ),
                vorrq_u8(
                    vceqq_u8(chunk, vdupq_n_u8(b'*')),
                    vceqq_u8(chunk, vdupq_n_u8(b'+')),
                ),
            ),
            vorrq_u8(
                vorrq_u8(
                    vorrq_u8(
                        vceqq_u8(chunk, vdupq_n_u8(b'-')),
                        vceqq_u8(chunk, vdupq_n_u8(b'.')),
                    ),
                    vorrq_u8(
                        vceqq_u8(chunk, vdupq_n_u8(b'^')),
                        vceqq_u8(chunk, vdupq_n_u8(b'_')),
                    ),
                ),
                vorrq_u8(
                    vceqq_u8(chunk, vdupq_n_u8(b'`')),
                    vorrq_u8(
                        vceqq_u8(chunk, vdupq_n_u8(b'|')),
                        vceqq_u8(chunk, vdupq_n_u8(b'~')),
                    ),
                ),
            ),
        ),
    );
    vorrq_u8(alnum, punct)
}
