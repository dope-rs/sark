//! a WebSocket that a fiber holds, over the bytes of a stream

use dope_fiber::{
    file::{self, pipe},
    time,
};
use sark_ws::client;
use std::{error, fmt};

mod both;
mod come;
mod next;
mod out;
mod say;

pub use come::Come;
pub use next::Next;
pub use out::Out;
pub use say::Say;

/// a connection to a server, its two halves
///
/// ```
/// use dope_fiber::file::wires::Wires;
/// use sark_client::ws::{Over, Talk};
/// use std::path::Path;
///
/// /// one question, and the first message behind it
/// #[dope_fiber::fiber]
/// async fn ask(wires: Wires<1>, path: &Path, text: &str) -> Result<Option<String>, Over> {
///     let Ok(pipe) = wires.dial(path).await else {
///         return Ok(None);
///     };
///     let mut talk = Talk::dial(pipe, "localhost", "/rpc", 1 << 20).await?;
///     talk.out.text(text).await?;
///     talk.come.text().await
/// }
/// ```
pub struct Talk {
    pub come: Come,
    pub out: Out,
}

/// why a connection ends that has not ended well
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Over {
    /// the stream broke
    Cut(file::pipe::Cut),
    /// the server has not agreed to a WebSocket of ours
    Refused(client::Over),
    /// one of the two closed it with this code
    Closed(sark_ws::Close),
    /// it ended within a message
    Half,
    /// bytes, where text is spoken
    Binary,
    Late,
}

impl From<file::pipe::Cut> for Over {
    fn from(cut: file::pipe::Cut) -> Self {
        Self::Cut(cut)
    }
}

impl From<time::Elapsed> for Over {
    fn from(_: time::Elapsed) -> Self {
        Self::Late
    }
}

impl fmt::Display for Over {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cut(why) => why.fmt(f),
            Self::Refused(why) => why.fmt(f),
            Self::Closed(code) => code.fmt(f),
            Self::Half => f.write_str("the connection ended within a message"),
            Self::Binary => f.write_str("the server sent bytes, and no text"),
            Self::Late => f.write_str("the server did not answer in time"),
        }
    }
}

impl error::Error for Over {}

impl Talk {
    /// asks for the upgrade and waits for a yes; no message may be longer than `most` bytes
    #[dope_fiber::fiber]
    pub async fn dial(pipe: pipe::Pipe, host: &str, path: &str, most: usize) -> Result<Self, Over> {
        use crate::ws::both::Both;
        use std::{cell::RefCell, rc::Rc};
        let both = Both::new(pipe, (host, path), most)?;
        let both = Rc::new(RefCell::new(both));
        let mut come = Come(both.clone());
        // the first news of a connection is that it stands
        if come.text().await?.is_none() {
            return Err(file::pipe::Cut::Lost.into());
        }
        Ok(Self {
            come,
            out: Out(both),
        })
    }
}
