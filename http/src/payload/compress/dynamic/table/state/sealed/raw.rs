use crate::payload::compress::dynamic::{
    mode::{Direct, records},
    table::{
        self,
        slot::Slot,
        state::{Place, Row, sealed::Fresh},
    },
};

/// # Safety
/// The row must be vacant in this storage, with the field already written to the arena.
pub(super) unsafe fn insert(
    parts: &mut table::raw::PartsMut<'_, Direct>,
    fresh: &Fresh<'_>,
    slot: Slot,
    row: Row,
) {
    let shared = table::raw::Parts {
        state: &*parts.state,
        ledger: &*parts.ledger,
        arena: &*parts.arena,
    };
    let field = fresh.field;
    let [names, exacts] = unsafe { table::raw::Tip::halves(parts.index) };
    let exact = table::raw::Find::new(shared, [field.name, field.value], fresh.exact)
        .stack(exacts, row);
    let chain = match fresh.name {
        Some(tag) => {
            let name = table::raw::Find::new(shared, [field.name], tag).stack(names, row);
            if let Some(prior) = name {
                unsafe { parts.ledger.get_unchecked_mut(prior.place().index()) }
                    .chain
                    .retire::<1>();
            }
            records::Chain::new([tag, fresh.exact], [name, exact])
        }
        None => records::Chain::bare(fresh.exact, exact),
    };
    unsafe {
        if let Some(prior) = exact {
            parts
                .ledger
                .get_unchecked_mut(prior.place().index())
                .chain
                .retire::<2>();
        }
        *parts.ledger.get_unchecked_mut(row.place().index()) = records::Direct::new(slot, chain);
    }
}

/// # Safety
/// The place must be the oldest live record of this storage.
pub(super) unsafe fn remove(parts: &mut table::raw::PartsMut<'_, Direct>, place: Place) {
    unsafe {
        let chain = parts.ledger.get_unchecked(place.index()).chain;
        table::raw::Tip::unlist(parts.index, chain, place);
    }
}
