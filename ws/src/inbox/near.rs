use crate::frame;

/// what stands in front of the window
pub enum Near<R> {
    /// a message in one frame that is all there
    Front(frame::Front<R>),
    Dry,
    /// anything else, for `next`
    More,
}
