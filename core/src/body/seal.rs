use core::num::NonZero;

use o3::base::cell::region;
use sark_http::request::Id;
use sark_json::segment;

use crate::body::{AsciiU64, Contiguous, Segmented, credit};

pub trait Seal {}

impl Seal for () {}
impl Seal for usize {}
impl Seal for NonZero<usize> {}
impl Seal for AsciiU64 {}
impl Seal for Contiguous {}
impl Seal for Segmented {}
impl Seal for credit::Amount {}
impl Seal for credit::raw::Stored {}
impl<'id> Seal for region::Identity<'id> {}
impl<'d, T: segment::Decode<Id<'d>>> Seal for segment::Decoder<'d, T, Id<'d>> {}
