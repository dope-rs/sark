#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::server) enum Deadline {
    Ready,
    Expired,
    Wake,
    Critical,
}
