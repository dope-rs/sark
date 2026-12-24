use crate::reply;

/// what follows the head of an answer in parts: its body, or nothing
#[must_use]
pub enum Opened {
    Flows(reply::Sent),
    Ends(reply::Sent),
}
