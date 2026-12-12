use core::arch::aarch64::*;
use core::num::NonZero;

#[derive(Clone, Copy)]
pub(super) struct Lane(uint8x16_t);

impl Lane {
    pub(super) fn new<const CLASS: u8, const WIDTH: usize>(bytes: &[u8; WIDTH]) -> Self {
        const {
            assert!(WIDTH == 8 || WIDTH == 16);
        }
        // SAFETY: NEON and the load width are admitted at compile time.
        let lane = unsafe {
            if WIDTH == 16 {
                vld1q_u8(bytes.as_ptr())
            } else {
                vcombine_u8(vld1_u8(bytes.as_ptr()), vdup_n_u8(0))
            }
        };
        Self::classify::<CLASS>(lane)
    }

    fn classify<const CLASS: u8>(lane: uint8x16_t) -> Self {
        let nibbles = const {
            let mut table = [0; 16];
            let mut i = 0;
            while i < 128 {
                table[i & 15] |= ((super::CLASSES[i] & CLASS != 0) as u8) << (i >> 4);
                i += 1;
            }
            table
        };
        // SAFETY: the target supports NEON and both lookup tables are full lanes.
        unsafe {
            let bad = if CLASS == super::NAME {
                vmvnq_u8(valid_mask(lane))
            } else if CLASS == super::VALUE {
                let ctl = vcleq_u8(lane, vdupq_n_u8(0x1f));
                let tab = vceqq_u8(lane, vdupq_n_u8(b'\t'));
                vorrq_u8(vbicq_u8(ctl, tab), vceqq_u8(lane, vdupq_n_u8(0x7f)))
            } else if CLASS != super::DIGITS {
                let lo = vqtbl1q_u8(vld1q_u8(nibbles.as_ptr()), vandq_u8(lane, vdupq_n_u8(15)));
                let hi = vqtbl1q_u8(
                    vld1q_u8([1, 2, 4, 8, 16, 32, 64, 128, 0, 0, 0, 0, 0, 0, 0, 0].as_ptr()),
                    vshrq_n_u8::<4>(lane),
                );
                vmvnq_u8(vtstq_u8(lo, hi))
            } else {
                vcgtq_u8(vsubq_u8(lane, vdupq_n_u8(b'0')), vdupq_n_u8(9))
            };
            Self(bad)
        }
    }

    pub(super) fn group<const CLASS: u8>(group: &[[u8; 16]; 4]) -> Option<usize> {
        let masks = group.each_ref().map(Self::new::<CLASS, 16>);
        let [a, b, c, d] = masks;
        // SAFETY: the selected target supports NEON.
        let present = unsafe { vmaxvq_u8(vorrq_u8(vorrq_u8(a.0, b.0), vorrq_u8(c.0, d.0))) != 0 };
        if present { super::first(masks) } else { None }
    }

    fn bits(self) -> u64 {
        // SAFETY: each store and load fits its full local array under NEON.
        unsafe {
            let mut words = [0; 8];
            vst1q_u16(words.as_mut_ptr(), vreinterpretq_u16_u8(self.0));
            let words = words.map(u16::from_le);
            let pairs = vshrn_n_u16::<4>(vld1q_u16(words.as_ptr()));
            let mut bytes = [0; 8];
            vst1_u8(bytes.as_mut_ptr(), pairs);
            u64::from_le_bytes(bytes)
        }
    }

    pub(super) fn first<const WIDTH: usize>(self) -> Option<usize> {
        let bits = self.bits() & (u64::MAX >> ((16 - WIDTH) * 4));
        NonZero::new(bits).map(|n| (n.trailing_zeros() >> 2) as usize)
    }

    pub(super) fn next<const CLASS: u8>(bytes: &[u8; 16], at: usize) -> Option<usize> {
        let mask = Self::new::<CLASS, 16>(bytes);
        let bits = mask.bits() & ((u64::MAX << (at * 4)) << 4);
        NonZero::new(bits).map(|n| (n.trailing_zeros() >> 2) as usize)
    }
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
