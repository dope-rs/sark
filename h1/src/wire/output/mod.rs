use sark_http::payload::compress::{Compression, Gzip};
pub use sark_core::life::response::{Capture, Record};

pub mod sink;
pub use sink::{Error, Headers, Mode, gzip, head, identity};

pub struct Select<const GZIP: bool>;

pub trait Selected {
    type Compression: Compression;
}

impl Selected for Select<false> {
    type Compression = ();
}

impl Selected for Select<true> {
    type Compression = Gzip;
}

use std::convert::Infallible;
use crate::wire::Failure;
use sark_http::payload::fixed;

pub enum Continuation<'d, N, U, D, I = Infallible> {
    Inline(N),
    Fixed(N, fixed::Body<'d>),
    Deferred(N, D),
    External(U),
    Stream(N, I),
    Rejected(N, Failure),
}

mod egress;
pub use egress::{Destination, Transaction};
