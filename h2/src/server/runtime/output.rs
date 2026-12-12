use dope::manifold::network::conn::{Stated, egress};
use sark_core::manifold::client::io;

#[derive(Clone, Copy)]
pub(crate) enum Progress {
    Blocked,
    Committed,
}

pub(crate) enum End {
    Close(Stated),
    Closing,
    Keep,
}

/// Exact output failure after rejected payload owners and receipts are released.
#[derive(Debug)]
pub enum Failure {
    Capacity(egress::Reject),
    Input(io::Error),
    Mismatch(egress::Cause),
}
