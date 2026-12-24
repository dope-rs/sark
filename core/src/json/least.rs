/// a list of so many items is no shorter, if each of them has at least so many bytes
pub(super) fn list(count: usize, item: usize) -> usize {
    (count.wrapping_mul(1 + item) | 1).max(2)
}

/// the same for these items, which are asked themselves until it is enough to be coded
pub(super) fn items<M, T: crate::Encode<M>>(items: &[T]) -> usize {
    use crate::reply::Offer;
    let least = list(items.len(), T::LEAST);
    if least >= Offer::LEAST {
        return least;
    }
    let mut least = 1;
    for item in items {
        least += 1 + item.least();
        if least >= Offer::LEAST {
            break;
        }
    }
    least.max(2)
}

/// about so long is a list whose items are all as long as its first
#[inline(always)]
pub(super) fn alike<M, T: crate::Encode<M>>(items: &[T]) -> usize {
    match items {
        [first, ..] => list(items.len(), first.guess()),
        [] => list(0, 0),
    }
}
