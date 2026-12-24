use crate::role;

pub trait Sealed {}

impl Sealed for role::Server {}
impl Sealed for role::Client {}
