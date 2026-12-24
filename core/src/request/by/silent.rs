use crate::{head, request};

pub trait Silent<'a>: Sized {
    type Out;

    fn parse(self, text: request::Text<'a>) -> Result<Self::Out, request::Invalid>;

    fn put(self, slot: &mut head::Slot<Self::Out>, text: request::Text<'a>) {
        slot.put(self.parse(text));
    }
}

impl<'a, T> Silent<'a> for &mut request::By<T> {
    type Out = T;

    #[cold]
    fn parse(self, _: request::Text<'a>) -> Result<T, request::Invalid> {
        Err(request::Invalid::Type)
    }
}
