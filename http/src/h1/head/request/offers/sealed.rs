use crate::h1::{head::request::Route, switch};
use core::num::NonZero;

pub(super) fn upgrade(route: Route<&[u8]>) -> Option<(&[u8], NonZero<u32>)> {
    if !matches!(route.transition(), switch::Intent::Upgrade) {
        return None;
    }
    let start = route.line.target.end() + 11;
    let end = route.head_end().get() as usize - 2;
    // SAFETY: an admitted Upgrade has at least one offer in its complete field section.
    Some(unsafe {
        (
            route.bytes().get_unchecked(start..end),
            NonZero::new_unchecked(route.offers.compact_len() as u32),
        )
    })
}
