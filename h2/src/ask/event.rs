/// what a request hears next; `T` is what its asker keeps of it
pub enum Event<'a, 'w, T> {
    /// its answer begins: the status, and the lines of its head as text
    Head(&'a mut T, sark::Status, Vec<u8>),
    /// the next part of its body
    Part(&'a mut T, &'w [u8]),
    End(T),
    Cut(T, crate::Cut),
}
