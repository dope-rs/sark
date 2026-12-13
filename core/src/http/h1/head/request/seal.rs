use crate::request::Layout;

pub trait Seal {}

impl Seal for Layout {}
impl Seal for () {}
