use crate::{head, pack};

#[derive(Clone, Copy, Debug)]
pub struct Keys {
    all: [Option<Key>; Self::MOST],
    least: u32,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Key {
    name: &'static str,
    pub(super) parts: [(u64, u32); 2],
}

/// does each letter of a name stand for itself in a query
const fn is_plain(name: &[u8]) -> bool {
    let mut rest = name;
    while let [byte, tail @ ..] = rest {
        use crate::pack::Marks;
        if matches!(byte, b'=' | b'&' | b'+') || Marks::of(*byte).has_any(Marks::PATH) {
            return false;
        }
        rest = tail;
    }
    true
}

impl Key {
    const fn new(name: &'static str) -> Option<Self> {
        use crate::{pack::Huffman, request::pairs::bits::NEAR};
        let size = name.len() + b"=".len();
        let mut text = [b'='; 24];
        if size > text.len() || !is_plain(name.as_bytes()) {
            return None;
        }
        text.split_at_mut(name.len())
            .0
            .copy_from_slice(name.as_bytes());
        let Some((code, bits)) = Huffman::code::<16>(text.split_at(size).0) else {
            return None;
        };
        if bits > 2 * NEAR {
            return None;
        }
        let first = if bits < NEAR { bits } else { NEAR };
        let code = !u128::from_be_bytes(code);
        Some(Self {
            name,
            parts: [
                Self::part(code, first),
                Self::part(code << first, bits - first),
            ],
        })
    }

    const fn part(code: u128, bits: usize) -> (u64, u32) {
        let bits = bits as u32;
        (code.unbounded_shr(u128::BITS - bits) as u64, bits)
    }

    /// is it the key of `name=`
    #[inline(always)]
    pub(super) fn is_of(&self, name: &[u8]) -> bool {
        name.strip_suffix(b"=") == Some(self.name.as_bytes())
    }

    const fn skip(&self) -> u32 {
        self.parts[0].1 + self.parts[1].1
    }
}

impl Keys {
    pub(super) const MOST: usize = 8;

    /// does a page want nothing of its target but numbers
    pub const fn is_near<'d, A: crate::App<'d>, P: crate::Page<'d, A>>() -> bool {
        use crate::head::Fields;
        !P::READS && <P::Asks<'d> as Fields<'d>>::NUMBERS
    }

    pub const fn of<'d, A: crate::App<'d>, P: crate::Page<'d, A>>() -> Option<Self> {
        use crate::head::Fields;
        let names = <P::Asks<'d> as Fields<'d>>::QUERY;
        if !Self::is_near::<A, P>() || names.is_empty() || !names.is_plain() {
            return None;
        }
        let mut keys = Self {
            all: [None; Self::MOST],
            least: 0,
        };
        let mut at = 0;
        while let Some(name) = names.get(at) {
            if at == Self::MOST {
                return None;
            }
            let Some(key) = Key::new(name) else {
                return None;
            };
            keys.all[at] = Some(key);
            keys.least += key.skip() + 5 + if at == 0 { 0 } else { 8 };
            at += 1;
        }
        Some(keys)
    }

    /// takes the numbers that the code of a query tells, and gives how much of it is left for its letters
    #[inline(always)]
    pub(crate) fn read<'a, F: head::Fields<'a>>(
        &'static self,
        slots: &mut F::Slots,
        (code, left): (&'a [u8], usize),
    ) -> usize {
        let coded = pack::Coded::new(code);
        if self.least <= u64::BITS && left <= u64::BITS as usize {
            self.walk::<F, false>(slots, coded, left)
        } else {
            self.walk::<F, true>(slots, coded, left)
        }
    }

    #[inline(always)]
    fn walk<'a, F: head::Fields<'a>, const FAR: bool>(
        &'static self,
        slots: &mut F::Slots,
        coded: pack::Coded<'a>,
        left: usize,
    ) -> usize {
        use crate::request::pairs::bits::Bits;
        let mut bits = Bits::<FAR>::new(&self.all, coded, left);
        F::pairs(slots, &mut bits);
        bits.left
    }
}
