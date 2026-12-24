use std::{error, fmt};

/// a message that finds no room in the window
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Full;

impl fmt::Display for Full {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the window has no room for the message")
    }
}

impl error::Error for Full {}
