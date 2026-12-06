use core::{mem, ops};

use crate::field::base64::{
    Encoded, Error, TABLE,
    shape::{Shape, Tail},
};

mod sealed;

use sealed::{read, write};

/// Mutable storage used for an overlapping decode.
///
#[repr(transparent)]
pub struct Decoder<'a>(&'a mut [u8]);

struct View<'a> {
    bytes: &'a mut [u8],
    origin: usize,
    dst: usize,
}

impl<'a> Decoder<'a> {
    pub fn new(bytes: &'a mut [u8]) -> Self {
        Self(bytes)
    }

    /// Decodes an overlapping range whose output remains inside the owner.
    pub fn decode(&mut self, source: ops::Range<usize>, dst: usize) -> Result<usize, Error> {
        let origin = source.start;
        let stop = source.end;
        let cap = self.0.len();
        let input = self.0.get(source).ok_or(Error::Source {
            start: origin,
            end: stop,
            capacity: cap,
        })?;
        let shape = Encoded::new(input).shape()?;
        let len = shape.decoded();
        if dst > cap || len > cap - dst {
            return Err(Error::Output {
                start: dst,
                len,
                capacity: cap,
            });
        }
        let mut view = View {
            bytes: self.0,
            origin,
            dst,
        };
        if dst <= origin {
            forward(&mut view, 0, shape);
        } else {
            let skip = dst - origin;
            if skip < shape.groups() {
                backward(&mut view, Shape::full(skip));
                forward(&mut view, skip, shape);
            } else {
                backward(&mut view, shape);
            }
        }
        Ok(len)
    }
}

const _: () = assert!(mem::size_of::<Decoder<'_>>() == mem::size_of::<&mut [u8]>());

const VALUES: [u8; 256] = {
    let mut values = [u8::MAX; 256];
    let mut index = 0;
    while index != TABLE.len() {
        values[TABLE[index] as usize] = index as u8;
        index += 1;
    }
    values
};

fn forward(view: &mut View<'_>, skip: usize, shape: Shape) {
    let mut read_at = view.origin + skip * 4;
    let mut write_at = view.dst + skip * 3;
    let groups = shape.groups() - skip;
    for _ in 0..groups / 4 {
        let lanes = read::<16>(view, read_at).map(|byte| {
            byte.wrapping_add(16)
                .wrapping_add(3 * u8::from(byte == b'+'))
                .wrapping_sub(12 * u8::from(byte >= b'0'))
                .wrapping_sub(69 * u8::from(byte >= b'A'))
                .wrapping_sub(6 * u8::from(byte >= b'a'))
        });
        let mut out = [0; 12];
        for (group, dst) in lanes
            .as_chunks::<4>()
            .0
            .iter()
            .zip(out.as_chunks_mut::<3>().0)
        {
            *dst = quantum(*group);
        }
        write(view, write_at, out);
        read_at += 16;
        write_at += 12;
    }
    for _ in 0..groups % 4 {
        full(view, read_at, write_at);
        read_at += 4;
        write_at += 3;
    }
    tail(view, read_at, write_at, shape.tail());
}

fn backward(view: &mut View<'_>, shape: Shape) {
    let groups = shape.groups();
    tail(
        view,
        view.origin + groups * 4,
        view.dst + groups * 3,
        shape.tail(),
    );
    for group in (0..groups).rev() {
        full(view, view.origin + group * 4, view.dst + group * 3);
    }
}

fn full(view: &mut View<'_>, src: usize, dst: usize) {
    let bytes = read::<4>(view, src).map(symbol);
    write(view, dst, quantum(bytes));
}

fn quantum([a, b, c, d]: [u8; 4]) -> [u8; 3] {
    [(a << 2) | (b >> 4), (b << 4) | (c >> 2), (c << 6) | d]
}

fn tail(view: &mut View<'_>, src: usize, dst: usize, tail: Tail) {
    match tail {
        Tail::None => {}
        Tail::Two => {
            let [a, b] = read::<2>(view, src).map(symbol);
            write(view, dst, [(a << 2) | (b >> 4)]);
        }
        Tail::Three => {
            let [a, b, c] = read::<3>(view, src).map(symbol);
            write(view, dst, [(a << 2) | (b >> 4), (b << 4) | (c >> 2)]);
        }
    }
}

fn symbol(byte: u8) -> u8 {
    VALUES[usize::from(byte)]
}
