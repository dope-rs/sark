/// a code of the format and the bits behind it
#[derive(Clone, Copy)]
pub(super) struct Part {
    pub(super) code: u32,
    pub(super) extra: u32,
    pub(super) width: u32,
}

/// letters that are new, how many are copied behind them, and from how far back
#[derive(Clone, Copy)]
pub(super) struct Command {
    pub(super) insert: u32,
    pub(super) copy: u32,
    pub(super) distance: u32,
}

#[derive(Clone, Copy)]
struct Code {
    code: u16,
    extra: u8,
    width: u8,
}

/// a command as it is printed: its code and that of its distance, each with its extra bits
#[derive(Clone, Copy)]
pub(super) struct Coded {
    pub(super) extra: u64,
    pub(super) insert: u32,
    pub(super) far: u16,
    pub(super) code: u16,
    pub(super) width: u8,
    pub(super) distance: u8,
    pub(super) reach: u8,
}

/// the last two distances, a near one is said by its difference from them
pub(super) struct Ring([u32; 2]);

struct Rows {
    rows: [(u32, u32); 24],
    codes: [u8; 256],
}

static INSERT: Rows = Rows::new(
    [
        0, 0, 0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 7, 8, 9, 10, 12, 14, 24,
    ],
    0,
);
static COPY: Rows = Rows::new(
    [
        0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 7, 8, 9, 10, 24,
    ],
    2,
);

impl Rows {
    const fn new(widths: [u32; 24], first: u32) -> Self {
        let mut rows = [(0, 0); 24];
        let mut codes = [0; 256];
        let (mut at, mut from) = (0, first);
        while at < rows.len() {
            rows[at] = (from, widths[at]);
            let mut size = from as usize;
            while size < codes.len() {
                codes[size] = at as u8;
                size += 1;
            }
            from += 1 << widths[at];
            at += 1;
        }
        Self { rows, codes }
    }

    const fn part(&self, size: u32) -> Part {
        let mut code = self.codes[if size < 256 { size as usize } else { 255 }] as usize;
        while code + 1 < self.rows.len() && self.rows[code + 1].0 <= size {
            code += 1;
        }
        let (from, width) = self.rows[code];
        Part {
            code: code as u32,
            extra: size - from,
            width,
        }
    }
}

impl Part {
    const FIRST: [u32; 7] = [8, 6, 4, 0, 5, 7, 9];
    const SECOND: [u32; 7] = [14, 12, 10, 1, 11, 13, 15];

    const fn bare(code: u32) -> Self {
        Self {
            code,
            extra: 0,
            width: 0,
        }
    }

    const fn far(distance: u32) -> Self {
        let far = distance + 3;
        let width = far.ilog2() - 1;
        let half = far >> width & 1;
        Self {
            code: 14 + 2 * width + half,
            extra: far - ((2 + half) << width),
            width,
        }
    }
}

impl Ring {
    pub(super) const START: Self = Self([4, 11]);

    #[inline(always)]
    const fn part(&mut self, distance: u32) -> Part {
        let Self([first, second]) = *self;
        if distance == first {
            return Part::bare(0);
        }
        *self = Self([distance, first]);
        let steps = [
            distance.wrapping_sub(first).wrapping_add(3),
            distance.wrapping_sub(second).wrapping_add(3),
        ];
        match steps {
            [step @ 0..7, _] => Part::bare(Part::FIRST[step as usize]),
            [_, step @ 0..7] => Part::bare(Part::SECOND[step as usize]),
            _ => Part::far(distance),
        }
    }
}

static CODES: [[Code; 1024]; 2] = {
    let blank = Code {
        code: 0,
        extra: 0,
        width: 0,
    };
    let mut codes = [[blank; 1024]; 2];
    let mut at = 0;
    while at < 2048 {
        let (insert, copy) = (at as u32 >> 7 & 7, at as u32 & 127);
        let (code, extra, width) = wide(insert, copy, at >= 1024);
        codes[at / 1024][at % 1024] = Code {
            code,
            extra: extra as u8,
            width: width as u8,
        };
        at += 1;
    }
    codes
};

const fn wide(insert: u32, copy: u32, is_same: bool) -> (u16, u64, u32) {
    const CELLS: [[u32; 3]; 3] = [[128, 192, 384], [256, 320, 512], [448, 576, 640]];
    let copy = if copy < 2 { 2 } else { copy };
    let (insert, copy) = (INSERT.part(insert), COPY.part(copy));
    let cell = if is_same && insert.code < 8 && copy.code < 16 {
        64 * (copy.code >> 3)
    } else {
        CELLS[(insert.code >> 3) as usize][(copy.code >> 3) as usize]
    };
    (
        (cell + 8 * (insert.code & 7) + (copy.code & 7)) as u16,
        insert.extra as u64 | (copy.extra as u64) << insert.width,
        insert.width + copy.width,
    )
}

#[cold]
#[inline(never)]
fn rare(insert: u32, copy: u32, is_same: bool) -> (u16, u64, u32) {
    wide(insert, copy, is_same)
}

impl Coded {
    pub(super) const BLANK: Self = Self {
        extra: 0,
        insert: 0,
        far: 0,
        code: 0,
        width: 0,
        distance: 0,
        reach: 0,
    };
}

impl Command {
    pub(super) const BLANK: Self = Self {
        insert: 0,
        copy: 0,
        distance: 0,
    };

    #[inline(always)]
    pub(super) fn coded(self, ring: &mut Ring) -> Coded {
        const NONE: u8 = 64;
        let Self {
            insert,
            copy,
            distance,
        } = self;
        let distance = if copy == 0 {
            Part::bare(0)
        } else {
            ring.part(distance)
        };
        let is_same = copy != 0 && distance.code == 0;
        let (code, extra, width) = if insert < 8 && copy < 128 {
            let Code { code, extra, width } =
                CODES[usize::from(is_same)][(insert << 7 | copy) as usize % 1024];
            (code, extra.into(), width.into())
        } else {
            rare(insert, copy, is_same)
        };
        let is_known = (copy == 0) | (code < 128);
        Coded {
            extra,
            insert,
            far: distance.extra as u16,
            code,
            width: width as u8,
            distance: if is_known { NONE } else { distance.code as u8 },
            reach: distance.width as u8,
        }
    }
}
