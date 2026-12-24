use crate::head;

/// slots that borrow nothing, of a kind that looks at nothing beside them
pub struct Own<S>(S);

impl<S> head::Held<S> for Own<S> {
    const OWNS: bool = true;

    fn hold(slots: S) -> Option<Self> {
        Some(Self(slots))
    }

    fn give(self) -> S {
        self.0
    }
}
