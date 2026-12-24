/// whether the link can take more, is busy sending or has closed
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Way {
    Open,
    Busy,
    Shut,
}
