pub trait Sealed {}

impl Sealed for () {}
impl<I, P> Sealed for super::Active<I, P> {}
