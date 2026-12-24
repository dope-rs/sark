use crate::around;
use dope_manifold::log;

pub trait Access<L: log::Log>: Default {
    const ON: bool;

    fn slot(&mut self) -> Option<&mut Option<around::Record<L>>>;
}

impl<L: log::Log> Access<L> for () {
    const ON: bool = false;

    fn slot(&mut self) -> Option<&mut Option<around::Record<L>>> {
        None
    }
}

impl<L: log::Log> Access<L> for Option<around::Record<L>> {
    const ON: bool = true;

    fn slot(&mut self) -> Option<&mut Self> {
        Some(self)
    }
}
