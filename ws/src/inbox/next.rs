use crate::frame;
use dope::timer;

/// what a reader does now
pub enum Next<R> {
    More(timer::Due),
    Front(frame::Front<R>),
    Whole,
}
