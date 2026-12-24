use crate::pack::rows;

/// the name of a row, and what it is
#[derive(Clone, Copy, Debug)]
pub struct Label {
    pub(super) sort: rows::Sort,
    pub(super) name: rows::Place,
}
