use dope::manifold::network::listener::conn::write;
use dope::manifold::network::listener::conn::write::error;
use o3::buffer::write::consume;
use sark_core::manifold::client::io;

#[derive(Clone, Copy)]
pub(crate) enum Progress {
    Blocked,
    Committed,
}

pub(crate) enum End {
    Close,
    Keep,
}

/// Exact output failure after rejected payload owners and receipts are released.
#[derive(Debug)]
pub enum Failure {
    Capacity(write::Reject),
    Input(io::Error),
    Prefix(consume::Error),
    Mismatch(error::Cause),
}
