pub trait Seal {}

impl Seal for () {}

impl<T, const N: usize> Seal for super::Fields<T, N> {}
