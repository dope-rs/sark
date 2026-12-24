use crate::press::brotli::{
    command,
    print::{bits, count, trees},
    table,
};
use o3::data::bytes::write;

const ENDS: usize = table::LETTERS.next_power_of_two();

/// the codes of one text
pub(super) struct Book {
    letters: [u32; 512],
    commands: [u32; 1024],
    distance: [u32; 128],
}

/// its letters in their codes, and where each of them ends
pub(super) struct Spelled {
    text: Box<[u8; bits::ROOM + 8]>,
    ends: Box<[u32; ENDS]>,
}

impl Spelled {
    pub(super) fn new() -> Self {
        use crate::press::brotli::table::boxed;
        Self {
            text: boxed(0),
            ends: boxed(0),
        }
    }

    #[inline(always)]
    const fn end(&self, at: u32) -> u32 {
        self.ends[at as usize % ENDS]
    }

    #[inline(always)]
    fn cut(&self, from: u32, width: u32) -> u64 {
        use crate::press::brotli::print::bits::read;
        read(&self.text, from) & !(u64::MAX << width)
    }
}

/// a window of `State::MOST` letters, one block that is the last, its size in four digits
const START: bits::Run = bits::Run { text: 2, width: 5 };

/// one type of each block, distances as they are, and a letter's tree by the one in front of it
const PLAN: bits::Run = bits::Run {
    text: 1 << 9,
    width: 11,
};

/// two trees for letters, and which of them stands behind each (RFC 7932, 7.3)
const MAP: bits::Run = {
    let mut map = bits::Run { text: 0, width: 0 };
    map.put(0b0001, 4);
    map.put(0b01001, 5);
    map.put(0b1101, 4);
    map.put(6 | 5 << 3 | 2 << 6 | 3 << 9 | 1 << 12, 13);
    let mut at = 0;
    while at < 64 {
        let mut size = 0u32;
        while at < 64 && !is_second(at) {
            size += 1;
            at += 1;
        }
        if size != 0 {
            let width = size.ilog2();
            assert!(matches!(width, 2 | 3 | 5), "a run of this size has no code");
            match width {
                5 => map.put(0b01, 2),
                2 => map.put(0b011, 3),
                _ => map.put(0b111, 3),
            }
            map.put((size - (1 << width)) as u64, width);
        }
        if at < 64 {
            map.put(0, 1);
            at += 1;
        }
    }
    map.put(0, 1);
    map
};

const fn is_second(kind: u8) -> bool {
    use crate::press::brotli::table::class;
    let four = kind << 2;
    assert!(
        class(four) == class(four | 3),
        "a map tells no two letters of four apart"
    );
    class(four) != 0
}

impl Book {
    pub(super) const BLANK: Self = Self {
        letters: [0; 512],
        commands: [0; 1024],
        distance: [0; 128],
    };

    pub(super) fn plant(
        &mut self,
        count: &count::Count,
        size: u32,
        trees: &mut trees::Trees,
        out: &mut write::Packer<'_, '_>,
    ) {
        out.put(
            START.text | u64::from(size - 1) << START.width,
            START.width + 16,
        );
        PLAN.lay(out);
        out.flush();
        MAP.lay(out);
        out.flush();
        out.put(0, 1);
        let letters = self.letters.as_chunks_mut::<256>().0;
        for (counts, cells) in count.letters.as_chunks::<256>().0.iter().zip(letters) {
            trees.plant(counts, cells, out);
        }
        trees.plant(&count.commands[..704], &mut self.commands, out);
        trees.plant(&count.distance[..64], &mut self.distance, out);
    }

    #[inline(never)]
    pub(super) fn spell(&self, letters: &[[u16; 4]], spelled: &mut Spelled) {
        use o3::data::bytes::write::Spill;
        let mut text = Spill::new(spelled.text.as_mut_slice());
        let mut out = text.bits(bits::ROOM - 1);
        let mut end = 0;
        let ends = spelled.ends[1..].as_chunks_mut::<4>().0;
        for (four, ends) in letters.iter().zip(ends) {
            let mut run = bits::Run::default();
            for (letter, place) in four.iter().zip(ends) {
                run.cell(self.letters[usize::from(*letter) % 512]);
                *place = end + run.width;
            }
            end += run.width;
            run.lay(&mut out);
            out.flush();
        }
    }

    pub(super) fn print<'s, 'a>(
        &self,
        commands: &[command::Coded],
        spelled: &Spelled,
        mut out: write::Packer<'s, 'a>,
    ) -> write::Packer<'s, 'a> {
        let mut at = 0;
        let mut from = 0;
        for coded in commands {
            let mut head = bits::Run::from(self.commands[usize::from(coded.code) % 1024]);
            head.put(coded.extra, coded.width.into());
            let mut tail = bits::Run::from(self.distance[usize::from(coded.distance) % 128]);
            tail.put(coded.far.into(), coded.reach.into());
            at += coded.insert;
            let end = spelled.end(at);
            let width = end - from;
            if head.width + width + tail.width <= 56 {
                head.put(spelled.cut(from, width), width);
                head.put(tail.text, tail.width);
                head.lay(&mut out);
                out.flush();
                from = end;
                continue;
            }
            bits::Run::from(self.commands[usize::from(coded.code) % 1024]).lay(&mut out);
            out.flush();
            out.put(coded.extra, coded.width.into());
            out.flush();
            while from != end {
                let width = (end - from).min(56);
                out.put(spelled.cut(from, width), width);
                out.flush();
                from += width;
            }
            tail.lay(&mut out);
            out.flush();
        }
        out
    }
}
