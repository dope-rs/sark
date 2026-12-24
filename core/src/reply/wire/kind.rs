use crate::head;
use o3::data::bytes::write;

/// the lines of HTTP/1.1 that tell of a media type and a coding, with the name of a length behind them
#[derive(Clone, Copy, Debug)]
pub(crate) struct Kind {
    pub text: write::Fixed<192>,
    /// so much of the text without it
    pub size: usize,
}

impl Kind {
    pub(super) const fn new(media: &str, coding: Option<head::Coding>) -> Self {
        use crate::reply::Wire;
        let text = write::Fixed::new(b"\r\n").join(&Wire::One.lines(media, coding));
        Self {
            text: text.join(&Wire::One.name::<32>("content-length")),
            size: text.len(),
        }
    }
}
