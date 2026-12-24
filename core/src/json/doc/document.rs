use crate::{
    head,
    json::{
        self,
        doc::{self, chart, misfit, print, tape, view},
    },
    reply, request,
};
use o3::data::{self, bytes::write};
use std::cell;

/// letters that no row names any more may take up so much, and as much as all others
const LOOSE: usize = 4096;
/// what stands in front of letters that were not read
const PAD: &str = "]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]";
const _: () = assert!(PAD.len() == tape::FRONT);

/// any JSON, judged when it is read and kept with its own letters, for a page that does not know what comes
///
/// ```
/// use sark::json::{self, Value};
///
/// let text = br#"{"type":"sold","user":{"name":"kim","mail":"kim@example.com"}}"#;
/// let mut event: json::Document = json::Reader::parse(text)?;
///
/// // places have the paths of RFC 6901, and "" is all of it
/// let Some(Value::Text(kind)) = event.get("/type") else {
///     return Err(sark::Status::UNPROCESSABLE_CONTENT.into());
/// };
/// let tag = format!("was {kind}");
///
/// event.set("/tags", ["new"])?;
/// event.set("/tags/-", tag)?;
/// event.remove("/user/mail")?;
/// assert_eq!(
///     json::Writer::text(&event)?,
///     r#"{"type":"sold","user":{"name":"kim"},"tags":["new","was sold"]}"#
/// );
/// # Ok::<(), sark::Error>(())
/// ```
pub struct Document {
    text: Text,
    index: doc::chart::Chart,
}

/// letters, behind some others for who reads them in blocks
enum Text {
    Read(data::bytes::text::Str<Vec<u8>>),
    Own(String),
}

struct Arrays<'a> {
    rows: &'a mut [doc::row::Row],
    lists: &'a [chart::List],
    size: &'a cell::Cell<usize>,
}

impl Text {
    fn as_str(&self) -> &str {
        match self {
            Self::Read(text) => text.as_ref(),
            Self::Own(text) => text,
        }
    }

    /// writes more behind it, and says where that begins
    fn push(&mut self, more: &str) -> usize {
        let from = self.as_str().len() - tape::FRONT;
        match self {
            Self::Own(text) => text.push_str(more),
            Self::Read(_) => *self = Self::Own([self.as_str(), more].concat()),
        }
        from
    }
}

impl Document {
    /// what stands at this path; of members with one name it is the last one
    ///
    /// ```
    /// use sark::json::{self, Value};
    ///
    /// let text = br#"{"id":7,"lines":[{"sku":"A-1"},{"sku":"B/7"}],"a/b":true,"id":8}"#;
    /// let order: json::Document = json::Reader::parse(text)?;
    ///
    /// assert!(matches!(order.get("/lines/1/sku"), Some(Value::Text("B/7"))));
    /// let Some(Value::Number(id)) = order.get("/id") else {
    ///     return Err(sark::Status::UNPROCESSABLE_CONTENT.into());
    /// };
    /// assert_eq!(id.as_str().parse::<u64>()?, 8);
    ///
    /// // in a name ~1 stands for a slash and ~0 for a tilde
    /// assert!(matches!(order.get("/a~1b"), Some(Value::Bool(true))));
    ///
    /// // a list has places from 0 on, without zeros in front
    /// assert!(order.get("/lines/2").is_none());
    /// assert!(order.get("/lines/01").is_none());
    /// # Ok::<(), sark::Error>(())
    /// ```
    pub fn get(&self, path: &str) -> Option<json::Value<'_>> {
        self.view().get(0, path)
    }

    /// puts any value that can be written as JSON in this place, whose object or list has to be there
    ///
    /// ```
    /// use sark::json;
    ///
    /// let mut order: json::Document = json::Reader::parse(br#"{"state":"new","lines":[]}"#)?;
    /// order.set("/state", "paid")?;
    /// // a member that is not there yet comes behind the others
    /// order.set("/total", 12.5)?;
    /// // - is the place behind the last item
    /// order.set("/lines/-", json::Pairs(vec![("count", 2)]))?;
    /// order.set("/lines/0/count", 3)?;
    /// assert_eq!(
    ///     json::Writer::text(&order)?,
    ///     r#"{"state":"paid","lines":[{"count":3}],"total":12.5}"#
    /// );
    ///
    /// // it stays as it was if the path leads nowhere, or if the value would be too deep or too long to be read
    /// let misfit = order.set("/user/name", "kim").unwrap_err();
    /// assert_eq!(misfit.to_string(), r#"there is nothing at "/user""#);
    ///
    /// // of members with one name on its path only the last one stays, so that every reader finds the same
    /// let mut odd: json::Document = json::Reader::parse(br#"{"rank":1,"id":7,"rank":2}"#)?;
    /// odd.set("/rank", 3)?;
    /// assert_eq!(json::Writer::text(&odd)?, r#"{"id":7,"rank":3}"#);
    /// # Ok::<(), sark::Error>(())
    /// ```
    pub fn set<M>(&mut self, path: &str, value: impl crate::Encode<M>) -> Result<(), json::Misfit> {
        let mut text = Vec::new();
        match json::Writer::append(&value, &mut text) {
            Ok(()) => self.put(path, &text),
            Err(cause) => Err((path, misfit::Why::Broken(format!("{cause:#}"))).into()),
        }
    }

    /// takes an item away, or a member with all others of its name
    ///
    /// ```
    /// use sark::json;
    ///
    /// let text = br#"{"key":"a","name":"kim","key":"b","tags":[1,2,3]}"#;
    /// let mut user: json::Document = json::Reader::parse(text)?;
    /// user.remove("/key")?;
    /// user.remove("/tags/0")?;
    /// assert_eq!(json::Writer::text(&user)?, r#"{"name":"kim","tags":[2,3]}"#);
    ///
    /// let misfit = user.remove("/key").unwrap_err();
    /// assert_eq!(misfit.to_string(), r#"there is nothing at "/key""#);
    /// # Ok::<(), sark::Error>(())
    /// ```
    pub fn remove(&mut self, path: &str) -> Result<(), json::Misfit> {
        match self.view().spot(0, path)?.aim {
            view::Aim::Value(_, 0) => return Err((path, misfit::Why::Whole).into()),
            view::Aim::Value(..) => {}
            view::Aim::Member(_) | view::Aim::Item(_) => {
                return Err((path, misfit::Why::Missing).into());
            }
        }
        if let view::Aim::Value(from, at) = self.aim(path)?.aim {
            self.index.cut(from, at);
        }
        self.settle();
        Ok(())
    }

    /// the list at this path, to turn its items round or to cut it off
    ///
    /// ```
    /// use sark::json;
    ///
    /// let mut news: json::Document = json::Reader::parse(br#"{"items":["a","b","c"]}"#)?;
    /// let Some(mut items) = news.array("/items") else {
    ///     return Err(sark::Status::UNPROCESSABLE_CONTENT.into());
    /// };
    /// items.reverse();
    /// items.truncate(2);
    /// drop(items);
    /// assert_eq!(json::Writer::text(&news)?, r#"{"items":["c","b"]}"#);
    /// # Ok::<(), sark::Error>(())
    /// ```
    pub fn array(&mut self, path: &str) -> Option<json::Array<'_>> {
        use crate::json::doc::view::Kind;
        let spot = self.view().spot(0, path).ok()?;
        let view::Aim::Value(_, mut at) = spot.aim else {
            return None;
        };
        if self.view().kind(at) != Kind::List {
            return None;
        }
        if spot.twin.is_some() || !self.index.is_charted() {
            if let view::Aim::Value(_, there) = self.aim(path).ok()?.aim {
                at = there;
            }
            self.chart();
        }
        let items = self.index.items(at + 1)?;
        let rows = self.index.rows.get_mut(items)?;
        let size = cell::Cell::from_mut(&mut self.index.size);
        Some(json::Array::new(rows, size))
    }

    /// every list in it, however deep it lies, in an order of its own
    ///
    /// ```
    /// use sark::json;
    ///
    /// let mut table: json::Document = json::Reader::parse(b"[[3,1,2],[],[6,5]]")?;
    /// for mut row in table.arrays() {
    ///     row.rotate_right(1);
    /// }
    /// assert_eq!(json::Writer::text(&table)?, "[[5,6],[2,3,1],[]]");
    /// # Ok::<(), sark::Error>(())
    /// ```
    pub fn arrays(&mut self) -> impl Iterator<Item = json::Array<'_>> {
        if !self.index.is_charted() {
            self.chart();
        }
        Arrays {
            rows: &mut self.index.rows,
            lists: &self.index.lists,
            size: cell::Cell::from_mut(&mut self.index.size),
        }
    }

    /// of letters behind a front, and of rows as they are written
    fn loose(text: String, rows: Vec<doc::row::Row>) -> Self {
        Self {
            text: Text::Own(text),
            index: doc::chart::Chart::loose(rows),
        }
    }

    fn view(&self) -> view::View<'_> {
        self.index.view(&self.text.as_str()[tape::FRONT..])
    }

    #[cold]
    fn chart(&mut self) {
        self.index.loosen();
        if let Some(chart) = doc::chart::Chart::loose(self.index.rows.clone()).charted() {
            self.index = chart;
        }
    }

    /// where a path leads once each name on it is there once
    fn aim<'p>(&mut self, path: &'p str) -> Result<view::Spot<'p>, misfit::Stop<'p>> {
        self.index.loosen();
        loop {
            let spot = self.view().spot(0, path)?;
            let Some((open, name)) = &spot.twin else {
                return Ok(spot);
            };
            let text = &self.text.as_str()[tape::FRONT..];
            self.index.single(text, *open, name);
        }
    }

    fn put(&mut self, path: &str, text: &[u8]) -> Result<(), json::Misfit> {
        let part = json::Reader::parse::<Self, _>(text).map_err(|error| {
            let why = match error.cause {
                request::Invalid::Depth => misfit::Why::Deep,
                request::Invalid::Long => misfit::Why::Long,
                _ => misfit::Why::Broken(error.to_string()),
            };
            (path, why)
        })?;
        if self.view().spot(0, path)?.depth > part.index.room() {
            return Err((path, misfit::Why::Deep).into());
        }
        use crate::json::doc::tape::VIEW;
        let letters = part.text.as_str();
        let letters = &letters[tape::FRONT..letters.len() - VIEW];
        let size = self.text.as_str().len() + letters.len() + path.len();
        let count = (self.index.count + part.index.count).max(path.len()) + 2;
        if size > u32::MAX as usize || count >= doc::row::Row::MOST as usize {
            return Err((path, misfit::Why::Long).into());
        }
        let aim = self.aim(path)?.aim;
        let from = self.text.push(letters);
        let mut rows = Vec::with_capacity(part.index.count + 1);
        let (span, mut sign) = match &aim {
            view::Aim::Value(_, at) => (*at..self.view().end(*at), self.index.rows[*at].sign()),
            view::Aim::Item(open) | view::Aim::Member((open, _)) => self.view().gap(*open),
        };
        if let view::Aim::Member((_, name)) = &aim {
            let from = self.text.push(&format!("\"{name}\""));
            rows.push(doc::row::Row::string(name).at(from).signed(sign));
            sign = b':';
        }
        let first = rows.len();
        let part = &part.index.rows[..part.index.count];
        rows.extend(part.iter().map(|row| row.at(row.from() + from)));
        rows[first] = rows[first].signed(sign);
        self.index.rows.splice(span, rows);
        self.settle();
        Ok(())
    }

    /// behind a change: its size, and none of the letters that nobody names if they are many
    fn settle(&mut self) {
        use std::mem::take;
        self.index = doc::chart::Chart::loose(take(&mut self.index.rows));
        if self.text.as_str().len() > 2 * self.index.size + LOOSE {
            let (text, rows) = self.view().copy(PAD, &self.index.rows);
            *self = Self::loose(text, rows);
        }
    }

    fn read(text: &[u8], mode: tape::Mode, room: usize) -> Option<(Self, usize)> {
        use crate::json::doc::tape::{FEW, Tape};
        let mut scan = Tape::read(text, mode)?;
        let count = scan.count;
        let mut index = if count <= FEW {
            let mut lanes = [b']'; FEW * 8 + 256];
            doc::chart::Chart::read::<FEW>(&mut scan, room, &mut [0; FEW * 3 + 32], &mut lanes)?
        } else {
            let mut lanes = vec![b']'; 5 * count + 256];
            let mut work = vec![0; 2 * count + count / 2 + 40];
            doc::chart::Chart::read::<256>(&mut scan, room, &mut work, &mut lanes)?
        };
        let mut bytes = scan.bytes;
        if scan.is_coded {
            use crate::json::doc::coded::strings;
            let text = &mut bytes[tape::FRONT..];
            index.size -= strings(text, &mut index.rows, &scan.words)?;
        }
        let text = Text::Read(data::bytes::text::Str::new(bytes).ok()?);
        Some((Self { text, index }, scan.len))
    }
}

impl<'a> Iterator for Arrays<'a> {
    type Item = json::Array<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let &chart::List { first, count, .. } = self.lists.split_off_last()?;
        self.rows.split_off_mut((first + count) as usize..)?;
        let rows = self.rows.split_off_mut(first as usize..)?;
        Some(json::Array::new(rows, self.size))
    }
}

/// `null`
impl Default for Document {
    fn default() -> Self {
        Self::from(json::Value::Null)
    }
}

/// a part of a document as a document of its own
///
/// ```
/// use sark::json;
///
/// let event: json::Document = json::Reader::parse(br#"{"id":7,"data":{"n":[1,2]}}"#)?;
/// let data = event.get("/data").ok_or(sark::Status::UNPROCESSABLE_CONTENT)?;
/// let data = json::Document::from(data);
/// assert_eq!(json::Writer::text(&data)?, r#"{"n":[1,2]}"#);
/// # Ok::<(), sark::Error>(())
/// ```
impl From<json::Value<'_>> for Document {
    fn from(value: json::Value<'_>) -> Self {
        use crate::json::doc::value::{Fields, Items};
        let letters = match value {
            json::Value::Null => "null",
            json::Value::Bool(true) => "true",
            json::Value::Bool(false) => "false",
            json::Value::Number(number) => number.as_str(),
            json::Value::Text(text) => {
                let row = doc::row::Row::string(text);
                return Self::loose(format!("{PAD}\"{text}\""), vec![row]);
            }
            json::Value::Array(Items(walk)) | json::Value::Object(Fields(walk)) => {
                let mut rows = vec![doc::row::Row::BLANK.signed(b':')];
                walk.view.order(walk.open, &mut rows);
                let (text, rows) = walk.view.copy(PAD, &rows);
                return Self::loose(text, rows);
            }
        };
        let row = doc::row::Row::BLANK
            .signed(b':')
            .coded(letters.len(), false);
        Self::loose(format!("{PAD}{letters}"), vec![row])
    }
}

/// what a document takes that is read out of this text: rows for each sign, lists for some, a pad around them
fn cost(text: &[u8]) -> usize {
    let signs = text.iter().filter(|byte| b",:[]{}".contains(byte));
    512 + text.len() + signs.count() * 4 * size_of::<doc::row::Row>()
}

impl crate::Decode<'_> for Document {
    fn decode(input: &mut json::Reader<'_>) -> Result<Self, json::Error> {
        let mut text = input.place.text();
        if text.len() > u32::MAX as usize {
            return Err(input.fail(request::Invalid::Long));
        }
        let mut size = 0;
        if input.place.left != usize::MAX {
            size = cost(&text[input.place.at..]);
            if size > input.place.left {
                return Err(input.fail(request::Invalid::Room));
            }
        }
        use o3::data::bytes::json::DEPTH;
        let read = if input.place.room != DEPTH || input.place.at != 0 {
            input.peek();
            Self::read(&text[input.place.at..], tape::Mode::Inner, input.place.room)
        } else {
            use crate::json::read::look::is_blank;
            while let [rest @ .., byte] = text
                && is_blank(*byte)
            {
                text = rest;
            }
            Self::read(text, tape::Mode::Plain, input.place.room)
                .or_else(|| Self::read(text, tape::Mode::Blank, input.place.room))
        };
        let Some((doc, len)) = read else {
            return Err(input.fail(request::Invalid::Long));
        };
        input.place.at += len;
        input.place.pay(size)?;
        Ok(doc)
    }
}

impl crate::Encode for Document {
    fn encode(&self, out: &mut json::Writer<'_>) {
        if self.index.is_cut() {
            self.view().value(0).encode(out);
        } else {
            print::Print(self.view()).run(self.index.count, out);
        }
    }

    #[inline(always)]
    fn least(&self) -> usize {
        self.index.size
    }
}

impl crate::Response for Document {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        out.write(self)
    }
}

impl reply::Body for Document {
    const MEDIA: &'static reply::Media = &reply::JSON;

    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()> {
        if self.index.size > out.spare() {
            let size = self.text.as_str().len();
            out.text.reserve(head.most() + size + print::Print::SLACK);
        }
        out.json(&self, head)
    }

    #[inline(always)]
    fn least(&self) -> usize {
        self.index.size
    }
}

impl<'a> head::Fields<'a> for Document {
    type Slots = ();
    type Held = head::Own<()>;
}

impl<'a> request::Argument<'a> for Document {
    const BODY: Option<request::Media> = Some(request::Media::Json);

    fn take(req: &request::Request<'a>, (): ()) -> Result<Self, crate::Refusal> {
        req.json().map_err(crate::Refusal::from)
    }
}
