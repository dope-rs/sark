#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Deadline {
    Ready,
    Expired,
    Wake,
    Critical,
}
