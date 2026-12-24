#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Media {
    Any,
    Json,
    Form,
}

impl Media {
    pub fn is_named(self, named: Option<&[u8]>) -> bool {
        let Some(named) = named else {
            return self == Self::Any;
        };
        match self {
            Self::Any => true,
            Self::Json => is_name(named, b"application/json") || is_like(named),
            Self::Form => is_name(named, b"application/x-www-form-urlencoded"),
        }
    }
}

/// is this its name, whatever parameters stand behind it
fn is_name(named: &[u8], name: &[u8]) -> bool {
    let parts = named.trim_ascii_start().split_at_checked(name.len());
    parts.is_some_and(|(own, rest)| {
        own.eq_ignore_ascii_case(name) && matches!(rest.trim_ascii_start(), [] | [b';', ..])
    })
}

/// a kind of its own that is written as JSON
fn is_like(named: &[u8]) -> bool {
    use crate::request::Part;
    let own = Part::cut(named, b';').0.trim_ascii();
    let end = own.split_last_chunk::<5>();
    end.is_some_and(|(kind, end)| !kind.is_empty() && end.eq_ignore_ascii_case(b"+json"))
}
