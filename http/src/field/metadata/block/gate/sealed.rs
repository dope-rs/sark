use crate::field::metadata::block::{Plan, Response};

pub trait Sealed {}

impl Sealed for Plan {}
impl Sealed for Response {}
