use std::fmt;

/// what is wrong with a value
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Invalid {
    Missing,
    Auth,
    Twice,
    Unknown,
    Type,
    Range,
    Long,
    Byte,
    Number,
    Escape,
    Utf8,
    Depth,
    End,
    /// there is no memory for what it says
    Room,
}

impl Invalid {
    pub const fn is_broken(self) -> bool {
        matches!(
            self,
            Self::Byte | Self::Number | Self::Escape | Self::Utf8 | Self::Depth | Self::End
        )
    }
}

impl fmt::Display for Invalid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Missing => "it is missing",
            Self::Auth => "nobody comes in without it",
            Self::Twice => "it stands here twice",
            Self::Unknown => "nobody knows this name",
            Self::Type => "a value of another type is wanted",
            Self::Range => "the number is out of its range",
            Self::Long => "it is too long",
            Self::Byte => "this letter may not stand here",
            Self::Number => "this is no number",
            Self::Escape => "this escape cannot be read",
            Self::Utf8 => "this is no UTF-8",
            Self::Depth => "it is nested too deep",
            Self::End => "the text ends too early",
            Self::Room => "there is no memory for all of it",
        })
    }
}
