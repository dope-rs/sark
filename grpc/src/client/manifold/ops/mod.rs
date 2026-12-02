use crate::client::receive;

pub mod cancels;

pub trait Upload {
    const CONSUMED: crate::Reason;
}

impl Upload for receive::UnaryKey {
    const CONSUMED: crate::Reason = crate::Reason::RequestConsumed;
}

impl Upload for receive::StreamKey {
    const CONSUMED: crate::Reason = crate::Reason::BidiConsumed;
}

impl Upload for () {
    const CONSUMED: crate::Reason = crate::Reason::BidiSendConsumed;
}
