use core::num::NonZero;

use o3::{base::cell::region, buffer::segments};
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
impl Seal for segments::Count {}
impl Seal for credit::Amount {}
impl<C> Seal for credit::Stored<'_, C> {}
impl Seal for region::Identity<'_> {}
impl<'d, T: segment::Decode<Id<'d>>> Seal for segment::Decoder<'d, T, Id<'d>> {}
