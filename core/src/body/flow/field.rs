use crate::body::{admit, flow};
use o3::mem::slot;

pub trait Field {
    type Storage;
    fn storage(&self) -> &Self::Storage;
    fn storage_mut(&mut self) -> &mut Self::Storage;
}

impl Field for flow::Flushed<'_, ()> {
    type Storage = ();
    fn storage(&self) -> &() {
        &self.0
    }
    fn storage_mut(&mut self) -> &mut () {
        self.0.get_mut()
    }
}

impl<'d, C: flow::Buffer<'d>, I: Copy, R: Copy, A> Field
    for slot::Occupied<'_, flow::Receiver<'d, C, I, R, admit::Buffered, A>>
{
    type Storage = C::Storage<I, R>;
    fn storage(&self) -> &Self::Storage {
        &self.source
    }
    fn storage_mut(&mut self) -> &mut Self::Storage {
        &mut self.get_mut().source
    }
}

impl<'d, C: flow::Buffer<'d>, P> Field for flow::Flushed<'_, flow::Pages<'d, C, P>> {
    type Storage = flow::Segments<'d>;
    fn storage(&self) -> &Self::Storage {
        &self.retained
    }
    fn storage_mut(&mut self) -> &mut Self::Storage {
        &mut self.0.get_mut().retained
    }
}

impl<'d, C: flow::Buffer<'d>, B: admit::Extent> Field
    for flow::Flushed<'_, flow::Receiver<'d, C, (), (), admit::Open, C::Parts, B>>
{
    type Storage = C::Storage<(), ()>;
    fn storage(&self) -> &Self::Storage {
        &self.source
    }
    fn storage_mut(&mut self) -> &mut Self::Storage {
        &mut self.0.get_mut().source
    }
}
