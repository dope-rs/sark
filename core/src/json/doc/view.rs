use crate::json::{
    self,
    doc::{self, chart, misfit},
};
use std::{borrow, ops, slice};

/// a document for who reads it, looks something up in it or writes it
#[derive(Clone, Copy)]
pub(super) struct View<'a> {
    pub(super) text: &'a str,
    pub(super) rows: &'a [doc::row::Row],
    /// the lists that hold other lists, by their brackets
    pub(super) lists: &'a [chart::List],
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Leaf,
    List,
    Object,
}

/// where a path leads
pub(super) struct Spot<'p> {
    pub(super) aim: Aim<'p>,
    /// so many brackets stand open there
    pub(super) depth: usize,
    /// a name on the way that its object has more than once
    pub(super) twin: Option<Name<'p>>,
}

/// the bracket of an object, and one of its names
type Name<'p> = (usize, borrow::Cow<'p, str>);

pub(super) enum Aim<'p> {
    /// the row where a member or an item begins, and the one where its value does
    Value(usize, usize),
    /// a member that is not there yet
    Member(Name<'p>),
    /// behind the last item of the list with this bracket
    Item(usize),
}

/// over the rows where the items of a list or the members of an object begin
#[derive(Clone)]
pub(super) struct Walk<'a> {
    pub(super) view: View<'a>,
    /// the row of its bracket
    pub(super) open: usize,
    place: Place<'a>,
}

#[derive(Clone)]
enum Place<'a> {
    /// here the next one begins, or the end stands
    Row(usize),
    /// as they are charted
    Items(slice::Iter<'a, doc::row::Row>),
}

impl<'a> View<'a> {
    fn sign(self, at: usize) -> u8 {
        self.rows.get(at).map_or(0, |row| row.sign())
    }

    fn letters(self, row: doc::row::Row) -> &'a str {
        let span = row.from()..row.from() + row.len();
        self.text.get(span).unwrap_or_default()
    }

    /// a string without its quotes
    pub(super) fn string(self, at: usize) -> &'a str {
        let letters = self.rows.get(at).map_or("", |row| self.letters(*row));
        let text = letters.strip_prefix('"').unwrap_or_default();
        text.strip_suffix('"').unwrap_or_default()
    }

    pub(super) fn kind(self, at: usize) -> Kind {
        if self.rows.get(at).is_some_and(|row| row.len() != 0) {
            return Kind::Leaf;
        }
        match self.sign(at + 1) {
            b'[' => Kind::List,
            b'{' => Kind::Object,
            _ => Kind::Leaf,
        }
    }

    pub(super) fn value(self, at: usize) -> json::Value<'a> {
        use crate::json::{
            Number,
            doc::value::{Fields, Items},
        };
        match self.kind(at) {
            Kind::List => return json::Value::Array(Items(Walk::new(self, at + 1))),
            Kind::Object => return json::Value::Object(Fields(Walk::new(self, at + 1))),
            Kind::Leaf => {}
        }
        let letters = self.rows.get(at).map_or("", |row| self.letters(*row));
        match letters.as_bytes() {
            [b'"', ..] => json::Value::Text(self.string(at)),
            [b't', ..] => json::Value::Bool(true),
            [b'f', ..] => json::Value::Bool(false),
            [b'n', ..] | [] => json::Value::Null,
            _ => json::Value::Number(Number::new(letters)),
        }
    }

    /// the row behind the value that begins here
    pub(super) fn end(self, at: usize) -> usize {
        let mut end = at + 1;
        if self.kind(at) == Kind::Leaf {
            return end;
        }
        let mut depth = 0_usize;
        for row in self.rows.get(end..).unwrap_or_default() {
            end += 1;
            match row.sign() {
                b'[' | b'{' => depth += 1,
                b']' | b'}' => depth -= 1,
                _ => {}
            }
            if depth == 0 {
                break;
            }
        }
        end
    }

    fn solid(self, mut at: usize) -> usize {
        while self.rows.get(at).is_some_and(|row| row.is_void()) {
            at += 1;
        }
        at
    }

    /// where the first item or member begins, or the end stands
    fn first(self, open: usize) -> usize {
        let next = self.solid(open + 1);
        let is_blank = self.rows.get(open).is_some_and(|row| row.len() == 0);
        if is_blank && matches!(self.sign(next), b']' | b'}') {
            next
        } else {
            open
        }
    }

    /// the rows of the list or the object with this bracket as they are written
    pub(super) fn order(self, open: usize, to: &mut Vec<doc::row::Row>) {
        let end = self.end(open - 1);
        let first = self.lists.partition_point(|list| list.open < open as u32);
        let inner = self.lists.get(first);
        if inner.is_none_or(|list| list.open as usize >= end) {
            for row in &self.rows[open..end] {
                if !row.is_void() {
                    to.push(*row);
                } else if row.sign() == b'[' {
                    to.push(doc::row::Row::BLANK.signed(b'['));
                }
            }
            return;
        }
        let (mut sign, start) = (self.sign(open), to.len());
        for mut at in Walk::new(self, open) {
            to.push(self.rows[at].signed(sign));
            sign = b',';
            if self.sign(at + 1) == b':' {
                at += 1;
                to.push(self.rows[at]);
            }
            if self.kind(at) != Kind::Leaf {
                self.order(at + 1, to);
            }
        }
        if to.len() == start {
            to.push(doc::row::Row::BLANK.signed(sign));
        }
        to.push(self.rows[end - 1]);
    }

    /// what one more item or member takes the place of, and the sign in front of it
    pub(super) fn gap(self, open: usize) -> (ops::Range<usize>, u8) {
        let first = self.first(open);
        if first == open {
            let close = self.end(open - 1) - 1;
            (close..close, b',')
        } else {
            (open..first, self.sign(open))
        }
    }

    /// the last member of this name, and whether there is one before it
    fn member(self, open: usize, name: &str) -> Option<(usize, bool)> {
        let mut same = Walk::new(self, open).filter(|at| self.string(*at) == name);
        let first = same.next()?;
        Some(same.last().map_or((first, false), |last| (last, true)))
    }

    /// where an item begins, or how many there are
    fn item(self, open: usize, index: usize) -> Result<usize, usize> {
        let mut count = 0;
        for at in Walk::new(self, open) {
            if count == index {
                return Ok(at);
            }
            count += 1;
        }
        Err(count)
    }

    pub(super) fn get(self, at: usize, path: &str) -> Option<json::Value<'a>> {
        match self.spot(at, path).ok()?.aim {
            Aim::Value(_, at) => Some(self.value(at)),
            Aim::Member(_) | Aim::Item(_) => None,
        }
    }

    /// where a path leads that begins at the value in this row
    pub(super) fn spot<'p>(self, at: usize, path: &'p str) -> Result<Spot<'p>, misfit::Stop<'p>> {
        use crate::json::doc::steps::Steps;
        let mut steps = Steps::new(path)?;
        let (mut from, mut at) = (at, at);
        let (mut depth, mut twin) = (0, None);
        let mut here = "";
        while let Some(step) = steps.next()? {
            use crate::json::doc::misfit::Why;
            let open = at + 1;
            let is_last = steps.is_over();
            depth += 1;
            match self.kind(at) {
                Kind::Leaf => return Err((here, Why::Leaf)),
                Kind::List if step.name == "-" && is_last => {
                    let aim = Aim::Item(open);
                    return Ok(Spot { aim, depth, twin });
                }
                Kind::List if step.name == "-" => return Err((step.path, Why::Missing)),
                Kind::List => {
                    let index = doc::steps::index(&step.name).ok_or((step.path, Why::Index))?;
                    let item = self.item(open, index);
                    from = item.map_err(|len| (step.path, Why::Behind(len)))?;
                    at = from;
                }
                Kind::Object => match self.member(open, &step.name) {
                    Some((last, has_more)) => {
                        if has_more && twin.is_none() {
                            twin = Some((open, step.name));
                        }
                        from = last;
                        at = last + 1;
                    }
                    None if is_last => {
                        let aim = Aim::Member((open, step.name));
                        return Ok(Spot { aim, depth, twin });
                    }
                    None => return Err((step.path, Why::Missing)),
                },
            }
            here = step.path;
        }
        let aim = Aim::Value(from, at);
        Ok(Spot { aim, depth, twin })
    }

    /// the letters of these rows alone, and the rows over them
    pub(super) fn copy(self, front: &str, rows: &[doc::row::Row]) -> (String, Vec<doc::row::Row>) {
        let mut text = front.to_owned();
        let rows = rows.iter().map(|row| {
            let from = text.len() - front.len();
            text.push_str(self.letters(*row));
            row.at(from)
        });
        let rows = rows.collect();
        (text, rows)
    }
}

impl<'a> Walk<'a> {
    pub(super) fn new(view: View<'a>, open: usize) -> Self {
        let list = view
            .lists
            .binary_search_by_key(&open, |list| list.open as usize);
        let place = match list {
            Ok(at) => Place::Items(view.rows[view.lists[at].items()].iter()),
            Err(_) => Place::Row(view.first(open)),
        };
        Self { view, open, place }
    }
}

impl Iterator for Walk<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<usize> {
        let view = self.view;
        match &mut self.place {
            Place::Items(items) => {
                let item = items.find(|item| !item.is_void())?;
                Some(item.from())
            }
            Place::Row(at) => {
                let here = view.solid(*at);
                if !matches!(view.sign(here), b'[' | b'{' | b',') {
                    return None;
                }
                let is_named = view.sign(here + 1) == b':';
                *at = view.end(here + usize::from(is_named));
                Some(here)
            }
        }
    }
}
