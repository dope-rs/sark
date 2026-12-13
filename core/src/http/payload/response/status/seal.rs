use crate::http::payload::response::status::{Code, Constant};

pub trait Seal {}

impl Seal for Code {}
impl<S: Constant> Seal for S {}
