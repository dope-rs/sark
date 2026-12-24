use crate::press;

/// what all answers of a worker are written with
pub struct Ink {
    pub press: press::Press,
    pub clock: crate::Clock,
}
