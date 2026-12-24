use o3::data::bytes::write;

/// bits of the longest code
pub(super) const WIDTH: usize = 12;
const NAMES: usize = 24;
const ROOM: usize = 1 << 10;

/// a prefix code from the counts of its letters, and its description (RFC 7932, 3.5)
pub(super) struct Trees {
    leaves: [u32; ROOM],
    names: [u16; ROOM],
    sums: [u32; ROOM],
    ups: [u16; ROOM],
    marks: Marks,
}

struct Marks {
    list: [Mark; ROOM],
    size: usize,
    counts: [u32; NAMES],
}

#[derive(Clone, Copy)]
struct Mark {
    name: u8,
    extra: u8,
    width: u8,
}

impl Marks {
    const BLANK: Self = Self {
        list: [Mark {
            name: 0,
            extra: 0,
            width: 0,
        }; ROOM],
        size: 0,
        counts: [0; NAMES],
    };

    #[inline(always)]
    fn push(&mut self, name: u8, extra: u8, width: u8) {
        self.list[self.size % ROOM] = Mark { name, extra, width };
        self.size += 1;
        self.counts[usize::from(name) % NAMES] += 1;
    }

    #[inline(always)]
    fn again(&mut self, width: u8, count: usize) {
        if count < 3 {
            for _ in 0..count {
                self.push(width, 0, 0);
            }
        } else {
            self.run::<16, 2>(count - 3);
        }
    }

    #[inline(always)]
    fn skip(&mut self, count: usize) {
        if count < 3 {
            for _ in 0..count {
                self.push(0, 0, 0);
            }
        } else {
            self.run::<17, 3>(count - 3);
        }
    }

    fn run<const NAME: u8, const BITS: u8>(&mut self, mut more: usize) {
        let from = self.size % ROOM;
        loop {
            self.push(NAME, more as u8 & ((1 << BITS) - 1), BITS);
            let Some(next) = (more >> BITS).checked_sub(1) else {
                break;
            };
            more = next;
        }
        if let Some(run) = self.list.get_mut(from..self.size) {
            run.reverse();
        }
    }
}

impl Trees {
    pub(super) const fn new() -> Self {
        Self {
            leaves: [0; ROOM],
            names: [0; ROOM],
            sums: [0; ROOM],
            ups: [0; ROOM],
            marks: Marks::BLANK,
        }
    }

    #[inline(always)]
    fn gather(&mut self, counts: &[u32]) -> usize {
        let mut size = 0;
        for (row, eight) in counts.as_chunks::<8>().0.iter().enumerate() {
            if *eight == [0; 8] {
                continue;
            }
            for (name, count) in (8 * row..).zip(eight) {
                self.names[size % ROOM] = name as u16;
                self.sums[size % ROOM] = count << 10 | name as u32;
                size += usize::from(*count != 0);
            }
        }
        let size = size % (ROOM - 1);
        self.sort(size);
        size
    }

    #[inline(always)]
    fn sort(&mut self, size: usize) {
        const HEADS: usize = 64;
        let mut heads = [0u16; HEADS];
        let some = &self.sums[..size];
        for leaf in some {
            heads[(leaf >> 10).min(63) as usize] += 1;
        }
        let mut from = 0;
        for head in &mut heads {
            from += *head;
            *head = from - *head;
        }
        let many = usize::from(heads[HEADS - 1]);
        for leaf in some {
            let head = &mut heads[(leaf >> 10).min(63) as usize];
            self.leaves[usize::from(*head) % ROOM] = *leaf;
            *head += 1;
        }
        if let Some(many) = self.leaves.get_mut(many..size) {
            many.sort_unstable();
        }
    }

    #[inline(always)]
    fn depths<const MOST: usize>(&mut self, size: usize) -> [u32; 16] {
        let Self {
            leaves, sums, ups, ..
        } = self;
        leaves[size % ROOM] = u32::MAX;
        leaves[(size + 1) % ROOM] = u32::MAX;
        let (mut leaf, mut root) = (0, 0);
        for next in 0..size - 1 {
            sums[next % ROOM] = u32::MAX;
            let mut sum = 0;
            for _ in 0..2 {
                let (one, two) = (leaves[leaf % ROOM] >> 10, sums[root % ROOM]);
                let is_leaf = one <= two;
                sum += if is_leaf { one } else { two };
                ups[root % ROOM] = next as u16;
                leaf += usize::from(is_leaf);
                root += usize::from(!is_leaf);
            }
            sums[next % ROOM] = sum;
        }
        let mut inner = [0u32; 32];
        sums[(size - 2) % ROOM] = 0;
        inner[0] = 1;
        for at in (0..size - 2).rev() {
            let depth = sums[usize::from(ups[at % ROOM]) % ROOM] + 1;
            sums[at % ROOM] = depth;
            inner[depth as usize % 32] += 1;
        }
        let most = sums[0] as usize + 1;
        let mut depths = [0; 16];
        for depth in 1..=most.min(31) {
            depths[depth.min(MOST)] += 2 * inner[depth - 1] - inner[depth];
        }
        if most > MOST {
            even::<MOST>(&mut depths);
        }
        depths
    }

    #[inline(always)]
    fn name<const N: usize>(&self, size: usize, depths: [u32; 16], cells: &mut [u32; N]) {
        let mut codes = [0u32; 16];
        for depth in 1..WIDTH {
            codes[depth + 1] = (codes[depth] + depths[depth]) << 1;
        }
        let (mut depth, mut left) = (WIDTH, depths[WIDTH]);
        for leaf in &self.leaves[..size] {
            while left == 0 {
                depth -= 1;
                left = depths[depth % 16];
            }
            cells[*leaf as usize % ROOM % N] = depth as u32;
            left -= 1;
        }
        for name in &self.names[..size] {
            let cell = &mut cells[usize::from(*name) % N];
            let width = *cell;
            let code = &mut codes[width as usize % 16];
            *cell = code.reverse_bits() >> (24 - width) | width;
            *code += 1;
        }
    }

    pub(super) fn plant<const N: usize>(
        &mut self,
        counts: &[u32],
        cells: &mut [u32; N],
        out: &mut write::Packer<'_, '_>,
    ) {
        let size = self.gather(counts);
        if size < 2 {
            let only = self.leaves[..size].first().map_or(0, |leaf| leaf & 1023);
            cells[only as usize % N] = 0;
            out.put(1 | u64::from(only) << 4, 4 + (counts.len() - 1).ilog2() + 1);
            out.flush();
            return;
        }
        let depths = self.depths::<WIDTH>(size);
        self.name(size, depths, cells);
        self.walk(size, cells);
        self.describe(out);
    }

    #[inline(always)]
    fn walk<const N: usize>(&mut self, size: usize, cells: &[u32; N]) {
        let Self { names, marks, .. } = self;
        marks.size = 0;
        marks.counts = [0; NAMES];
        let (mut next, mut before, mut count) = (0, 8, 0);
        for name in &names[..size] {
            let name = usize::from(*name);
            let width = cells[name % N] as u8;
            if name == next && width == before {
                count += 1;
                next += 1;
                continue;
            }
            marks.again(before, count);
            marks.skip(name - next);
            if width == before {
                count = 1;
            } else {
                marks.push(width, 0, 0);
                count = 0;
            }
            before = width;
            next = name + 1;
        }
        marks.again(before, count);
    }

    #[inline(always)]
    fn describe(&mut self, out: &mut write::Packer<'_, '_>) {
        const ORDER: [usize; 18] = [1, 2, 3, 4, 0, 5, 17, 6, 16, 7, 8, 9, 10, 11, 12, 13, 14, 15];
        const WIDTHS: [(u64, u32); 6] = [(0, 2), (7, 4), (3, 3), (2, 2), (1, 2), (15, 4)];
        let counts = self.marks.counts;
        let mut cells = [0; 32];
        let size = self.gather(&counts);
        let is_one = size == 1;
        if is_one {
            cells[usize::from(self.names[0]) % 32] = 1;
        } else {
            let depths = self.depths::<5>(size);
            self.name(size, depths, &mut cells);
        }
        let order = ORDER.map(|name| (cells[name] & 255) as usize);
        let skip = match order {
            [0, 0, 0, ..] => 3,
            [0, 0, ..] => 2,
            _ => 0,
        };
        out.put(skip as u64, 2);
        let mut space = 32;
        for width in &order[skip..] {
            let (code, size) = WIDTHS[*width];
            out.put(code, size);
            out.flush();
            space -= if *width == 0 { 0 } else { 32 >> width };
            if space <= 0 {
                break;
            }
        }
        if is_one {
            cells = [0; 32];
        }
        for some in self.marks.list[..self.marks.size % ROOM].chunks(6) {
            for mark in some {
                use crate::press::brotli::print::bits::Run;
                Run::from(cells[usize::from(mark.name) % 32]).lay(out);
                out.put(mark.extra.into(), mark.width.into());
            }
            out.flush();
        }
    }
}

#[cold]
#[inline(never)]
fn even<const MOST: usize>(depths: &mut [u32; 16]) {
    let mut total: u32 = (1..=MOST)
        .map(|depth| depths[depth] << (MOST - depth))
        .sum();
    while total > 1 << MOST {
        depths[MOST] -= 1;
        if let Some(depth) = (1..MOST).rev().find(|depth| depths[*depth] != 0) {
            depths[depth] -= 1;
            depths[depth + 1] += 2;
        }
        total -= 1;
    }
}
