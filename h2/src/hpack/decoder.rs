use crate::hpack;
use dope_manifold::io;
use sark::{
    head,
    pack::{self, rows},
};

/// reads the blocks of a peer, and keeps the table that they build
pub(crate) struct Decoder {
    table: hpack::Table,
    pub(crate) begun: Option<Box<hpack::Begun>>,
}

impl Default for Decoder {
    fn default() -> Self {
        Self {
            table: hpack::Table::new(),
            begun: None,
        }
    }
}

/// is this a row that goes into no table and brings the value of `:path`
const fn is_path(first: u8) -> bool {
    first & 0xee == 4
}

#[inline(always)]
fn pick(live: &[rows::Entry], at: usize) -> Option<&rows::Entry> {
    use sark::pack::rows::Statics;
    Statics::TWO.get(at).or_else(|| {
        let ends = Statics::TWO.len() + live.len();
        live.get(ends.wrapping_sub(at.wrapping_add(1)))
    })
}

impl Decoder {
    #[inline(always)]
    pub(crate) fn read<'b>(
        &mut self,
        block: &'b [u8],
        (rows, tally): (&mut rows::Rows, &mut rows::Tally<'b>),
        paths: &'static head::Paths,
    ) -> Result<(), hpack::Fault> {
        let mut open = rows.open(tally);
        let mut block = block;
        loop {
            use crate::hpack::MOST;
            let near = self.table.near();
            let (first, rest, path) = loop {
                let (first, rest) = loop {
                    let [first, rest @ ..] = block else {
                        open.close(self.table.lend().1)?;
                        return Ok(());
                    };
                    let Some(row) = pick(near, usize::from(*first).wrapping_sub(129)) else {
                        break (*first, rest);
                    };
                    open.add(row);
                    block = rest;
                };
                let Some(path) = is_path(first)
                    .then(|| pack::rows::Part::short(rest))
                    .flatten()
                else {
                    break (first, rest, None);
                };
                let [code, from, tail] = path;
                if let Err(look) = open.near(code, from, paths) {
                    break (first, rest, Some(((look, code), tail)));
                }
                block = tail;
            };
            let read = if let Some((code, tail)) = path {
                block = tail;
                let read = open.path(code, paths, self.table.lend().1);
                read.map_err(hpack::Fault::from)
            } else if let 32..64 = first
                && open.is_empty()
            {
                block = self.resize(first, rest)?;
                Ok(())
            } else {
                let mut rest = rest;
                let read = self.literal(first, &mut rest, open.spot());
                block = rest;
                read.map(|put| open.count(put))
            };
            if read.is_err() || open.size() > MOST {
                open = open.settle(self.table.lend().1)?;
                if open.size() > MOST {
                    return Err(hpack::Fault::Calm);
                }
                read?;
            }
        }
    }

    pub(crate) fn section<'s>(
        &'s self,
        rows: &'s rows::Rows,
        tally: &'s rows::Tally<'s>,
    ) -> pack::rows::Section<'s> {
        pack::rows::Section::new(rows, self.table.text(), tally)
    }

    /// a long block may follow: it needs the room that dead letters take
    pub(crate) fn pack(&mut self) {
        self.table.pack();
    }

    /// the section is over, and its letters with it
    pub(crate) fn rest(&mut self, seen: &io::Seen<'_, '_>) {
        self.table.rest(seen);
    }

    /// a row that is not one byte, `first` is the first of it
    #[inline(never)]
    fn literal(
        &mut self,
        first: u8,
        place: &mut &[u8],
        spot: rows::Spot<'_>,
    ) -> Result<rows::Put, hpack::Fault> {
        let bits = match first {
            0..32 => 4,
            64..128 => 6,
            255 => 7,
            _ => return Err(hpack::Fault::Broken),
        };
        let index = pack::Integer::after(bits, first, place);
        let (index, mut block) = index.ok_or(hpack::Fault::Broken)?;
        let (rows, text) = self.table.lend();
        let known = pick(rows, (index as usize).wrapping_sub(1));
        if bits == 7 {
            *place = block;
            return Ok(spot.put(known.ok_or(hpack::Fault::Broken)?));
        }
        let label = match known {
            Some(row) => row.label(),
            None if index == 0 => {
                let name;
                (name, block) = pack::rows::Part::read(7, block).ok_or(hpack::Fault::Broken)?;
                text.label(name)?
            }
            None => return Err(hpack::Fault::Broken),
        };
        let value;
        (value, *place) = pack::rows::Part::read(7, block).ok_or(hpack::Fault::Broken)?;
        let row = text.row(label, value)?;
        if bits == 6 {
            use sark::pack::Full;
            let (Ok(()) | Err(Full)) = self.table.insert(row);
        }
        Ok(spot.put(&row))
    }

    #[cold]
    fn resize<'b>(&mut self, first: u8, block: &'b [u8]) -> Result<&'b [u8], hpack::Fault> {
        let size = pack::Integer::after(5, first, block);
        let (size, block) = size.ok_or(hpack::Fault::Broken)?;
        let narrow = self.table.narrow(size as usize);
        narrow.map_err(|_full| hpack::Fault::Broken)?;
        Ok(block)
    }
}
