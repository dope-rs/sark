pub(in crate::manifold) enum Stop {
    Ignored,
    Exchange(usize),
    Task,
}
