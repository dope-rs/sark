use core::{cell::Cell, ops};

use crate::http::field::base64::{Error, TABLE, shape::Shape};

pub(super) fn decode(
    bytes: &mut [u8],
    source: ops::Range<usize>,
    dst: usize,
) -> Result<usize, Error> {
    let bytes = Cell::from_mut(bytes).as_slice_of_cells();
    let start = source.start;
    let end = source.end;
    let capacity = bytes.len();
    let input = bytes.get(source).ok_or(Error::Source {
        start,
        end,
        capacity,
    })?;
    let shape = Shape::new(input)?;
    let tail = shape.check()?;
    let len = shape.decoded();
    let Some(out) = bytes.get(dst..).and_then(|out| out.get(..len)) else {
        return Err(Error::Output {
            start: dst,
            len,
            capacity,
        });
    };
    let groups = shape.groups();
    let (output, last) = out.as_chunks::<3>();
    let shift = dst.saturating_sub(start);
    for (input, target) in groups.iter().zip(output).take(shift).rev() {
        full(input, target);
    }
    if let Some(input) = groups.get(shift..)
        && let Some(target) = output.get(shift..)
    {
        forward(input, target);
    }
    for (byte, value) in last.iter().zip(tail) {
        byte.set(value);
    }
    Ok(len)
}

const VALUES: [u8; 256] = {
    let mut values = [u8::MAX; 256];
    let mut index = 0;
    while index != TABLE.len() {
        values[TABLE[index] as usize] = index as u8;
        index += 1;
    }
    values
};

fn forward(input: &[[Cell<u8>; 4]], output: &[[Cell<u8>; 3]]) {
    let (source, rest) = input.as_chunks::<4>();
    let (target, end) = output.as_chunks::<4>();
    for (batch, dest) in source.iter().zip(target) {
        let decoded = batch.each_ref().map(lane);
        for (slot, bytes) in dest.iter().zip(decoded) {
            write(slot, bytes);
        }
    }
    for (group, dest) in rest.iter().zip(end) {
        full(group, dest);
    }
}

fn lane(group: &[Cell<u8>; 4]) -> [u8; 3] {
    quantum(group.each_ref().map(|source| {
        let byte = source.get();
        byte.wrapping_add(16)
            .wrapping_add(3 * u8::from(byte == b'+'))
            .wrapping_sub(12 * u8::from(byte >= b'0'))
            .wrapping_sub(69 * u8::from(byte >= b'A'))
            .wrapping_sub(6 * u8::from(byte >= b'a'))
    }))
}

fn full(input: &[Cell<u8>; 4], output: &[Cell<u8>; 3]) {
    let bytes = input.each_ref().map(|byte| VALUES[usize::from(byte.get())]);
    write(output, quantum(bytes));
}

fn quantum([a, b, c, d]: [u8; 4]) -> [u8; 3] {
    [(a << 2) | (b >> 4), (b << 4) | (c >> 2), (c << 6) | d]
}

fn write(output: &[Cell<u8>; 3], bytes: [u8; 3]) {
    for (dest, byte) in output.iter().zip(bytes) {
        dest.set(byte);
    }
}
