pub(in crate::manifold) enum Reset {
    Missing,
    Cancelled,
}

pub(in crate::manifold) enum Termination {
    Retained,
    Removed,
    InputFinished,
    Cancelled,
}

pub(in crate::manifold) enum Stop {
    Ignored,
    Exchange(usize),
    Task,
}
