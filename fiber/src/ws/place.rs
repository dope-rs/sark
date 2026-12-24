use sark_ws::{frame, role};

pub enum Place {
    Front(frame::Front<role::Server>),
    Own,
}
