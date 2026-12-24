/// one request on a stream of its own, and what came back
#[derive(Default)]
pub struct Talk {
    pub(super) wire: Vec<u8>,
    pub(super) at: usize,
    pub(super) is_cut: bool,
    pub said: Vec<u8>,
    /// once it is over: whole, or the code of its reset
    pub end: Option<Result<(), u64>>,
}
