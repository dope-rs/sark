use crate::qpack;
use sark::{head, pack::rows};

/// the lines of a section, of a peer for whom we keep no rows
pub(crate) struct Block<'b>(&'b [u8]);

impl<'b> Block<'b> {
    /// whoever leans on rows that nobody keeps is broken
    pub(crate) const fn new(section: &'b [u8]) -> Result<Self, qpack::Broken> {
        match section {
            [0, 0, lines @ ..] => Ok(Self(lines)),
            _ => Err(qpack::Broken),
        }
    }

    pub(crate) fn read(
        self,
        text: &mut rows::Pad,
        (room, tally): (&mut rows::Rows, &mut rows::Tally<'b>),
        paths: &'static head::Paths,
    ) -> Result<(), qpack::Broken> {
        let Self(mut block) = self;
        let mut open = room.open(tally);
        while let [first, rest @ ..] = block {
            use sark::head::LIMIT;
            let at = usize::from(*first).wrapping_sub(192);
            if at < 63 {
                open.add(row(at)?);
                block = rest;
                continue;
            }
            if matches!(first, 0x51 | 0x71)
                && let Some([code, from, tail]) = rows::Part::short(rest)
            {
                if let Err(look) = open.near(code, from, paths) {
                    open.path((look, code), paths, text)?;
                }
                block = tail;
                continue;
            }
            block = rest;
            let put = literal(*first, &mut block, text, open.spot())?;
            open.count(put);
            if open.size() > LIMIT {
                open = open.settle(text)?;
                if open.size() > LIMIT {
                    break;
                }
            }
        }
        Ok(open.close(text)?)
    }
}

fn row(at: usize) -> Result<&'static rows::Entry, qpack::Broken> {
    use sark::pack::rows::Statics;
    Statics::THREE.get(at).ok_or(qpack::Broken)
}

/// a row that is not one byte, `first` is the first of it
fn literal(
    first: u8,
    place: &mut &[u8],
    text: &mut rows::Pad,
    spot: rows::Spot<'_>,
) -> Result<rows::Put, qpack::Broken> {
    use sark::pack::Integer;
    let label = match first {
        192.. => {
            let index;
            (index, *place) = Integer::after(6, first, place).ok_or(qpack::Broken)?;
            return Ok(spot.put(row(index as usize)?));
        }
        80..=95 | 112..=127 => {
            let index;
            (index, *place) = Integer::after(4, first, place).ok_or(qpack::Broken)?;
            row(index as usize)?.label()
        }
        32..=63 => {
            let name;
            (name, *place) = rows::Part::after(3, first, place).ok_or(qpack::Broken)?;
            text.label(name)?
        }
        _ => return Err(qpack::Broken),
    };
    let value;
    (value, *place) = rows::Part::read(7, place).ok_or(qpack::Broken)?;
    Ok(spot.put(&text.row(label, value)?))
}
