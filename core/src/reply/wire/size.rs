use crate::reply;

/// how long a body is: told when it stands, known before, open to its end, or not said at all
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Size {
    Later(reply::Places),
    Known(u64),
    Open,
    None,
}
