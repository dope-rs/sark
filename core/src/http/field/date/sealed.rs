use crate::http::field::date::{Omit, Stamp};

pub trait Sealed {}

impl Sealed for Omit {}
impl Sealed for Stamp {}
