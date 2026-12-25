use crate::{
    json::{self, doc::view},
    reply,
};
use o3::data::bytes::write;

/// what stands at one place of a [`Document`](json::Document), to match on; its lists and objects are iterators
///
/// ```
/// use sark::json::{self, Value};
///
/// // a walk over all of it is a function that calls itself
/// fn sum(value: Value<'_>) -> f64 {
///     match value {
///         Value::Number(number) => number.as_str().parse().unwrap_or(0.0),
///         Value::Array(items) => items.map(sum).sum(),
///         Value::Object(fields) => fields.map(|(_name, value)| sum(value)).sum(),
///         Value::Null | Value::Bool(_) | Value::Text(_) => 0.0,
///     }
/// }
///
/// let bill: json::Document = json::Reader::parse(br#"{"tea":2.5,"more":[1,{"tip":0.5}]}"#)?;
/// assert_eq!(bill.get("").map(sum), Some(4.0));
/// # Ok::<(), sark::Error>(())
/// ```
#[derive(Clone)]
pub enum Value<'a> {
    Null,
    Bool(bool),
    /// with the letters it was written with: `number.as_str().parse::<u64>()`
    Number(json::Number<'a>),
    Text(&'a str),
    Array(Items<'a>),
    Object(Fields<'a>),
}

/// the items of a list in a [`Document`](json::Document)
#[derive(Clone)]
pub struct Items<'a>(pub(super) view::Walk<'a>);

/// the members of an object as they are written: a name that is there twice comes twice, and [`Value::get`] gives the last
#[derive(Clone)]
pub struct Fields<'a>(pub(super) view::Walk<'a>);

impl<'a> Value<'a> {
    /// the same as [`Document::get`](json::Document::get), from here on
    ///
    /// ```
    /// use sark::json::{self, Value};
    ///
    /// let order: json::Document = json::Reader::parse(br#"[{"sku":"A-1"},{"sku":"B-7"}]"#)?;
    /// let Some(Value::Array(lines)) = order.get("") else {
    ///     return Err(sark::Status::UNPROCESSABLE_CONTENT.into());
    /// };
    /// for line in lines {
    ///     assert!(matches!(line.get("/sku"), Some(Value::Text("A-1" | "B-7"))));
    /// }
    /// # Ok::<(), sark::Error>(())
    /// ```
    pub fn get(&self, path: &str) -> Option<Self> {
        match self {
            Self::Array(Items(walk)) | Self::Object(Fields(walk)) => {
                walk.view.get(walk.open - 1, path)
            }
            _ => path.is_empty().then(|| self.clone()),
        }
    }
}

impl Items<'_> {
    /// how many are still to come
    pub fn len(&self) -> usize {
        self.0.clone().count()
    }

    pub fn is_empty(&self) -> bool {
        self.0.clone().next().is_none()
    }
}

impl Fields<'_> {
    /// how many are still to come
    pub fn len(&self) -> usize {
        self.0.clone().count()
    }

    pub fn is_empty(&self) -> bool {
        self.0.clone().next().is_none()
    }
}

impl<'a> Iterator for Items<'a> {
    type Item = Value<'a>;

    fn next(&mut self) -> Option<Value<'a>> {
        self.0.next().map(|at| self.0.view.value(at))
    }
}

impl<'a> Iterator for Fields<'a> {
    type Item = (&'a str, Value<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        let at = self.0.next()?;
        Some((self.0.view.string(at), self.0.view.value(at + 1)))
    }
}

impl crate::Encode for Value<'_> {
    fn encode(&self, out: &mut json::Writer<'_>) {
        match self {
            Self::Null => out.raw("null"),
            Self::Bool(value) => value.encode(out),
            Self::Number(number) => number.encode(out),
            Self::Text(text) => out.string(text),
            Self::Array(Items(walk)) | Self::Object(Fields(walk)) => {
                use crate::json::doc::print::Print;
                Print(walk.view).part(walk.open, out);
            }
        }
    }
}

impl reply::Body for Value<'_> {
    const MEDIA: &'static reply::Media = &reply::JSON;

    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()> {
        out.json(&self, head)
    }
}

impl reply::Response for Value<'_> {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        out.json(&self)
    }
}
