/// why a block is refused
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    Bad,
    Long,
    Unknown,
    /// letters whose code is none
    Broken,
}
