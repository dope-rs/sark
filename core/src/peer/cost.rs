/// what costs us more than the peer who does it
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cost {
    Frame,
    Grant,
    Reset,
    Blank,
    Broken,
}
