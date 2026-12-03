use crate::life;
use o3::mem::slot;

/// The actual destination of a fixed or streaming response.
pub trait StreamSlot<S> {
    type Owner;

    fn insert(self, source: Option<S>) -> Self::Owner;
}

impl<S> StreamSlot<S> for () {
    type Owner = ();

    fn insert(self, source: Option<S>) {
        drop(source);
    }
}

impl<'a, S> StreamSlot<S> for slot::raw::Vacant<'a, S> {
    type Owner = Option<slot::Occupied<'a, S>>;

    fn insert(self, source: Option<S>) -> Self::Owner {
        source.map(|source| self.insert(source))
    }
}

impl<'a, Tag, S> StreamSlot<S> for (slot::raw::Vacant<'a, super::Body<Tag, S>>, Tag) {
    type Owner = Option<slot::Occupied<'a, super::Body<Tag, S>>>;

    fn insert(self, source: Option<S>) -> Self::Owner {
        let (place, tag) = self;
        source.map(|stream| {
            place.insert(super::Body {
                tag,
                held: true,
                stream,
            })
        })
    }
}

pub enum State {
    Complete(life::Outcome),
    Streaming,
}
