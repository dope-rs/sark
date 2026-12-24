use std::{error, fmt};

/// how far a path led, and what was in the way
pub(super) type Stop<'p> = (&'p str, Why);

/// why a document was not changed: a path that leads nowhere, or a value that has no room in it
///
/// ```
/// use sark::json;
///
/// let mut order: json::Document = json::Reader::parse(br#"{"items":["tea"]}"#)?;
/// let misfit = order.set("/items/4", "milk").unwrap_err();
/// assert_eq!(misfit.to_string(), r#""/items/4" is behind the end of a list of 1"#);
/// # Ok::<(), sark::Error>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Misfit {
    path: String,
    why: Why,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Why {
    Slash,
    Tilde,
    Missing,
    /// a text, a number, `true`, `false` or `null` stands there
    Leaf,
    Index,
    /// behind the last item of a list of so many
    Behind(usize),
    Whole,
    Deep,
    Long,
    /// the value was not written, or not as JSON
    Broken(String),
}

impl From<Stop<'_>> for Misfit {
    fn from((path, why): Stop<'_>) -> Self {
        Self {
            path: path.to_owned(),
            why,
        }
    }
}

impl fmt::Display for Misfit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let path = &self.path;
        match &self.why {
            Why::Slash => write!(f, "{path:?} is not a path: it has to begin with /"),
            Why::Tilde => write!(f, "{path:?} is not a path: write ~0 for ~ and ~1 for /"),
            Why::Missing => write!(f, "there is nothing at {path:?}"),
            Why::Leaf => write!(f, "{path:?} is neither an object nor a list"),
            Why::Index => write!(f, "{path:?} is not a place in a list"),
            Why::Behind(len) => write!(f, "{path:?} is behind the end of a list of {len}"),
            Why::Whole => f.write_str("a document cannot be without a value"),
            Why::Deep => write!(f, "the value for {path:?} is nested too deep"),
            Why::Long => write!(f, "the value for {path:?} is too long"),
            Why::Broken(cause) => write!(f, "the value for {path:?} is not JSON: {cause}"),
        }
    }
}

impl error::Error for Misfit {}
