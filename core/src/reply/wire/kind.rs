use crate::{head, reply};
use o3::data::bytes::write;

/// the lines that tell of a media type and a coding, for one wire
#[derive(Clone, Copy, Debug)]
pub struct Kind {
    /// on HTTP/1.1 with the name of a length behind them
    pub text: write::Fixed<192>,
    pub lines: u8,
    pub weight: u16,
    /// so much of the text without it
    pub size: usize,
}

impl Kind {
    pub(super) const fn new(wire: reply::Wire, media: &str, coding: Option<head::Coding>) -> Self {
        use crate::reply::wire::weight;
        let mut text = match wire {
            reply::Wire::One => write::Fixed::new(b"\r\n"),
            reply::Wire::Two | reply::Wire::Three => write::Fixed::BLANK,
        };
        let (mut lines, mut total) = (0, 0);
        if !media.is_empty() {
            let (key, value) = ("content-type", media.as_bytes());
            text = text.join(&wire.keep::<160>(key, value));
            lines += 1;
            total += weight(key, value);
        }
        if let Some(coding) = coding {
            if !matches!(coding, head::Coding::Plain) {
                let (key, value) = ("content-encoding", coding.name().as_bytes());
                text = text.join(&wire.keep::<32>(key, value));
                lines += 1;
                total += weight(key, value);
            }
            let (key, value) = ("vary", b"accept-encoding");
            text = text.join(&wire.keep::<32>(key, value));
            lines += 1;
            total += weight(key, value);
        }
        let size = text.len();
        if matches!(wire, reply::Wire::One) {
            text = text.join(&wire.name::<32>("content-length"));
        }
        Self {
            text,
            lines,
            weight: total,
            size,
        }
    }
}
