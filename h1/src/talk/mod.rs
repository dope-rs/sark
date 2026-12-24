mod flow;
mod owed;
pub(crate) mod pipe;
mod site;
mod state;
pub(crate) mod whole;

pub(crate) use flow::Flow;
pub(crate) use owed::Owed;
pub(crate) use site::{Site, Went};
pub(crate) use state::State;

/// where a message stands, and what its page needs
pub(crate) type Own<'d, A> = (
    Option<State<<A as sark::App<'d>>::Held>>,
    <A as sark::App<'d>>::Work,
);

const CONTINUE: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n";
