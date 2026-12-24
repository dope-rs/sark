use crate::{
    head,
    pack::{self, rows},
};

const LEAST: usize = 256;

/// letters that were written just now: where they lie, they themselves, and what they are
type Fresh<'a> = (rows::Place, &'a [u8], pack::Marks);

/// the letters of rows, one behind the other
#[derive(Debug, Default)]
pub struct Pad {
    bytes: Vec<u8>,
    end: usize,
}

/// letters that were written behind the end are the last ones now
fn keep<'a>(text: &'a [u8], end: &mut usize, marks: pack::Marks) -> Result<Fresh<'a>, rows::Fault> {
    let at = *end;
    *end += text.len();
    if *end > rows::Place::OWN {
        return Err(rows::Fault::Long);
    }
    Ok((rows::Place::new(at, text.len()), text, marks))
}

impl Pad {
    #[inline(always)]
    fn put(&mut self, part: rows::Part<'_>) -> Result<Fresh<'_>, rows::Fault> {
        match part {
            rows::Part::Plain(bytes) => {
                let (room, end) = self.spare(bytes.len());
                let text = room.get_mut(..bytes.len()).ok_or(rows::Fault::Long)?;
                text.copy_from_slice(bytes);
                keep(text, end, pack::Marks::UNSEEN)
            }
            rows::Part::Coded(bytes) => self.decode(pack::Coded::new(bytes), 0),
        }
    }

    #[inline(always)]
    fn decode(&mut self, coded: pack::Coded<'_>, from: usize) -> Result<Fresh<'_>, rows::Fault> {
        use crate::pack::{Full, Huffman};
        let (room, end) = self.spare(Huffman::room(coded.end() / 8));
        let (size, marks) = Huffman::decode(coded, from, room)
            .ok_or(rows::Fault::Broken)?
            .map_err(|Full| rows::Fault::Long)?;
        keep(room.get(..size).unwrap_or_default(), end, marks)
    }

    #[inline(always)]
    pub fn label(&mut self, name: rows::Part<'_>) -> Result<rows::Label, rows::Fault> {
        use crate::pack::rows::Sort;
        let (name, text, marks) = self.put(name)?;
        let sort = Sort::of(text, marks);
        Ok(rows::Label { sort, name })
    }

    #[inline(always)]
    pub fn row(
        &mut self,
        rows::Label { sort, name }: rows::Label,
        value: rows::Part<'_>,
    ) -> Result<rows::Entry, rows::Fault> {
        use crate::pack::rows::Fact;
        let (value, text, marks) = self.put(value)?;
        let fact = Fact::judge(sort, text, marks);
        Ok(rows::Entry::new(rows::Field { name, value }, fact))
    }

    /// a path as text, or the query alone of one that is known
    #[inline(always)]
    pub(crate) fn path(
        &mut self,
        asked: &head::Asked<'_>,
        code: &[u8],
    ) -> Result<rows::Entry, rows::Fault> {
        let head::Asked::Known(path) = asked else {
            use crate::pack::rows::Statics;
            return self.row(Statics::TWO[3].label(), rows::Part::Coded(code));
        };
        let (value, is_bad) = self.query(code, path.from())?;
        let bad = if is_bad { rows::Entry::BAD } else { 0 };
        let name = rows::Place::default();
        let size = rows::Entry::lane(b"?".len() + value.size());
        Ok(rows::Entry {
            mark: (path.mark() + size) | bad,
            field: rows::Field { name, value },
            fact: 0,
        })
    }

    /// the letters of a query from a bit of its code on, and whether one of them has no place there
    #[inline(always)]
    pub(crate) fn query(
        &mut self,
        code: &[u8],
        from: usize,
    ) -> Result<(rows::Place, bool), rows::Fault> {
        use crate::request::Target;
        let (value, text, marks) = self.decode(pack::Coded::new(code), from)?;
        let is_bad = marks.has_any(pack::Marks::PATH) && !Target::is_query(text);
        Ok((value, is_bad))
    }

    pub fn copy(&mut self, from: &Self, row: &mut rows::Entry) {
        let rows::Field { name, value } = &mut row.field;
        for place in [name, value] {
            if !place.is_fixed()
                && let Ok((copy, ..)) = self.put(rows::Part::Plain(place.of(from.text())))
            {
                *place = copy;
            }
        }
    }

    /// room for so many letters more, and the end of those before them
    fn spare(&mut self, size: usize) -> (&mut [u8], &mut usize) {
        if self.bytes.len() - self.end < size {
            self.grow(size);
        }
        let room = self.bytes.get_mut(self.end..).unwrap_or_default();
        (room, &mut self.end)
    }

    #[cold]
    fn grow(&mut self, room: usize) {
        let size = (2 * (self.end + room)).max(LEAST);
        self.bytes.reserve_exact(size - self.bytes.len());
        self.bytes.resize(size, 0);
    }

    pub const fn text(&self) -> &[u8] {
        self.bytes.as_slice().split_at(self.end).0
    }

    pub const fn end(&self) -> usize {
        self.end
    }

    /// how many letters it holds or could hold
    pub const fn room(&self) -> usize {
        self.bytes.len()
    }

    pub fn cut(&mut self, end: usize) {
        self.end = self.end.min(end);
    }

    pub fn trim(&mut self, most: usize) {
        let most = most.max(self.end);
        if self.bytes.len() > most {
            self.bytes.truncate(most);
            self.bytes.shrink_to_fit();
        }
    }
}
