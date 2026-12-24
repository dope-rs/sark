use crate::head;

/// a kind that looks at the head itself
#[derive(Clone, Copy, Debug)]
pub enum Reads {}

impl<S> head::Held<S> for Reads {
    const OWNS: bool = false;

    fn hold(_: S) -> Option<Self> {
        None
    }

    fn give(self) -> S {
        match self {}
    }
}
