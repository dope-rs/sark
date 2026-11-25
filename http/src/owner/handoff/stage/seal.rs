use std::convert::Infallible;
use crate::request::body;

pub trait Seal {}

impl Seal for Infallible {}
impl Seal for body::Retained<'_, '_> {}
