use crate::press::brotli::{self, table};
use o3::data::bytes::write::swap;

fn whole(text: &[u8], run: usize) -> usize {
    let mut size = run;
    while size != text.len() && size != 0 && brotli::table::Table::is_inner(text[size - 1]) {
        size -= 1;
    }
    if size < 4 { run } else { size }
}

/// a text that nobody will look for again
#[cold]
#[inline(never)]
pub(super) fn text(
    mut state: brotli::state::State,
    text: &[u8],
    what: u64,
    table: &mut brotli::table::Table,
) -> brotli::state::State {
    if text.len() > brotli::state::State::MOST.saturating_sub(state.at) as usize {
        state.refuse();
        return state;
    }
    state.letters(state.edge.last, text, table);
    let end = text.last().copied().unwrap_or(0);
    state.note(what, text.len() as u32, end, table);
    state
}

/// a constant that is known by its place
#[inline(never)]
pub(super) fn site(
    mut state: brotli::state::State,
    what: u64,
    text: &[u8],
    table: &mut brotli::table::Table,
) -> brotli::state::State {
    use std::mem::replace;
    let now = table.rest.base + state.event;
    let site = table.rest.site(what);
    let last = replace(&mut site.last, now);
    let end = text.last().copied().unwrap_or(0);
    let size = text.len() as u32;
    if state.turn(last, what, size, end, table).is_some() {
        return state;
    }
    self::text(state, text, what, table)
}

/// how a text is looked for, where it has its place, and whether it stood there
type Entry = (table::Name, usize, bool);

/// a text that may come again
#[cold]
#[inline(never)]
pub(super) fn name<const SET: u128>(
    state: brotli::state::State,
    entry: Entry,
    text: &[u8],
    coded: Option<swap::Spelled<'_, SET>>,
    table: &mut brotli::table::Table,
) -> brotli::state::State {
    if let Some(coded) = coded {
        use o3::data::bytes::scan::Class;
        if !Class::<SET, false>::cut(text).1.is_empty() {
            return spelled(state, entry, coded, table);
        }
    }
    let from = table.rest.held.len() as u32;
    enter(state, entry, (text, from), table)
}

/// one that goes out with escapes in it
#[cold]
#[inline(never)]
fn spelled<const SET: u128>(
    mut state: brotli::state::State,
    entry: Entry,
    text: swap::Spelled<'_, SET>,
    table: &mut brotli::table::Table,
) -> brotli::state::State {
    use o3::data::bytes::write::Spill;
    use std::mem::take;
    if text.0.len() > brotli::state::State::MOST.saturating_sub(state.at) as usize {
        state.refuse();
        return state;
    }
    let from = table.rest.held.len() as u32;
    if entry.0.is_long() {
        table.rest.held.extend_from_slice(text.0);
    }
    let mut said = Spill::from(take(&mut table.rest.said));
    said.run(text);
    state = enter(state, entry, (said.live(), from), table);
    said.truncate(0);
    table.rest.said = said.into();
    state
}

#[inline(always)]
fn enter(
    mut state: brotli::state::State,
    (name, slot, is_known): Entry,
    (text, from): (&[u8], u32),
    table: &mut brotli::table::Table,
) -> brotli::state::State {
    use crate::press::brotli::table::Text;
    let size = text.len() as u32;
    if size > brotli::state::State::MOST.saturating_sub(state.at) {
        state.refuse();
        return state;
    }
    let end = text.last().copied().unwrap_or(0);
    let what = table.rest.name();
    let other = slot ^ 1;
    let is_older = table.texts[slot].last < table.texts[other].last;
    table.texts[if is_known | is_older { slot } else { other }] = Text {
        name,
        what,
        last: table.rest.base + state.event,
        size,
        from,
        end,
    };
    words(&mut state, text, table);
    state.note(what, size, end, table);
    state
}

/// looks up a text word by word, what came before goes out as a copy
fn words(state: &mut brotli::state::State, text: &[u8], table: &mut brotli::table::Table) {
    let from = table.rest.held.len() as u32;
    let last = table.rest.base + state.event;
    let end = from + text.len() as u32;
    table.rest.held.extend_from_slice(text);
    let (mut start, mut here, mut before) = (0, 0, state.edge.last);
    while let Some(key) = text.get(here..).and_then(<[u8]>::first_chunk) {
        use crate::press::brotli::table::Spot;
        let spot = Spot {
            key: u32::from_le_bytes(*key),
            last,
            at: state.at + here as u32,
            from: from + here as u32,
            end,
        };
        if let Some(found) = table.rest.spot(spot, state.event)
            && !state.is_over()
        {
            use crate::press::brotli::state::place;
            let copy = whole(&text[here..], table.rest.run([found, spot]));
            let source = found.last - table.rest.base;
            if here == 0 && table.log[place(source)][1] == found.at.into() {
                state.start(source, copy as u32, table);
            } else {
                state.letters(before, &text[start..here], table);
                state.open.copy = copy as u32;
                state.open.distance = spot.at - found.at;
            }
            let is_last = here + copy == text.len() && found.from + copy as u32 == found.end;
            if is_last && source != state.event {
                state.lag = state.event - source;
                return;
            }
            state.push(table);
            here += copy;
            start = here;
            before = text[here - 1];
        } else {
            here += 1;
        }
        let far = text.len().min(here + 32);
        while here < far && brotli::table::Table::is_inner(text[here - 1]) {
            here += 1;
        }
    }
    state.letters(before, &text[start..], table);
}
