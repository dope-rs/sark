mod flat;
pub(super) mod list;
pub(super) mod look;
mod numeral;
pub(super) mod object;
mod place;
pub(super) mod reader;
mod scalar;
mod string;

/// what a value takes among others of its kind: itself, and what it may own in pieces of 32 bytes at the least
pub(super) const fn weight<T>() -> usize {
    use std::mem::needs_drop;
    let size = size_of::<T>();
    if needs_drop::<T>() {
        size + 4 * size.div_ceil(3)
    } else {
        size
    }
}

/// what is left of so much memory when a list that is full takes one more item, for which it grows to twice its size
#[cold]
pub(super) const fn grown<T>(left: usize, had: usize) -> Option<usize> {
    let least = match size_of::<T>() {
        1 => 8,
        2..=1024 => 4,
        _ => 1,
    };
    let more = if had > least { had } else { least };
    left.checked_sub(more.saturating_mul(weight::<T>()))
}
