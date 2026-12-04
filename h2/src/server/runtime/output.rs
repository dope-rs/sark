use dope::manifold::network::conn::egress;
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
    Capacity(egress::Reject),
    Input(io::Error),
    Prefix(consume::Error),
    Mismatch(egress::Cause),
}
