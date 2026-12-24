use crate::reply;

/// what is known when the body has been laid: where its head ends, where it begins, how long it is
#[derive(Clone, Copy, Debug)]
pub struct Seal {
    pub front: usize,
    pub at: usize,
    pub size: usize,
    pub place: reply::Place,
    pub is_last: bool,
}
