/// who goes on with a page that has read its head
pub trait Again<'d, A: crate::App<'d>>: Sized {
    type Out;

    fn page<P: crate::Page<'d, A>>(self, page: P, held: P::Held) -> Self::Out;
}
