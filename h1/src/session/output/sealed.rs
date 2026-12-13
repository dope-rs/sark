pub trait Sealed {}

impl Sealed for () {}
impl<I> Sealed for Option<I> {}
impl<I, P> Sealed for super::Active<I, P> {}
