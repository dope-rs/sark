/// who takes the page found by a route or its refusal
pub trait Visit<'d, A: crate::App<'d>>: Sized {
    type Out;

    fn page<P: crate::Page<'d, A>>(self, page: P) -> Self::Out;

    fn miss(self, refusal: crate::Refusal) -> Self::Out;
}
