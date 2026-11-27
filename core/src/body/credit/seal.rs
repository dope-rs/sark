use o3::base::cell::region;

use crate::body::credit;

pub trait Seal {}

impl Seal for credit::raw::Stored {}
impl<'id> Seal for region::Identity<'id> {}

pub trait Balance {}
impl Balance for credit::Amount {}
impl Balance for () {}
