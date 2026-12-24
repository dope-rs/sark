use crate::reply;

/// what is known when the body has been laid: where its head ends, what lies between, where it begins, its size
#[derive(Clone, Copy, Debug)]
pub struct Seal {
    pub front: usize,
    pub gap: usize,
    pub at: usize,
    pub size: usize,
    pub place: reply::Place,
    pub is_last: bool,
}
