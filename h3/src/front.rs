use dope_manifold::io;

/// the kind and the size in front of a frame, and how many bytes said them
pub(crate) struct Front {
    pub kind: Kind,
    pub size: u64,
    pub width: usize,
}

/// the frames of RFC 9114 7.2 and RFC 9218 7.2
#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Data,
    Headers,
    Cancel,
    Settings,
    Promise,
    Goaway,
    /// MAX_PUSH_ID
    Most,
    /// PRIORITY_UPDATE of a request, and of a push
    Update,
    Pushed,
    /// one that only HTTP/2 has
    Old,
    Other,
}

impl From<u64> for Kind {
    fn from(kind: u64) -> Self {
        match kind {
            0 => Self::Data,
            1 => Self::Headers,
            3 => Self::Cancel,
            4 => Self::Settings,
            5 => Self::Promise,
            7 => Self::Goaway,
            13 => Self::Most,
            0xf0700 => Self::Update,
            0xf0701 => Self::Pushed,
            2 | 6 | 8 | 9 => Self::Old,
            _ => Self::Other,
        }
    }
}

impl Front {
    /// what a turn sees of its input, and holds of its output
    pub(crate) const WINDOW: usize = 16 << 10;

    /// the section of a HEADERS frame that stands whole in front
    pub(crate) fn head<'b>(input: &mut io::Input<'b>) -> Option<&'b [u8]> {
        let (width, size) = match input.bytes() {
            [1, size @ ..64, ..] => (2, usize::from(*size)),
            [1, high @ 64..128, low, ..] => (3, usize::from(*high & 63) << 8 | usize::from(*low)),
            _ => return None,
        };
        let whole = width + size;
        if whole > Self::WINDOW {
            return None;
        }
        let bytes: &'b [u8] = input.take(whole)?;
        bytes.get(width..)
    }

    pub(crate) fn read(bytes: &[u8], ended: bool) -> crate::Result<Option<Self>> {
        use dope_quic::codec::Reader;
        let mut reader = Reader::new(bytes);
        let (Ok(kind), Ok(size)) = (reader.varint(), reader.varint()) else {
            return if ended && !bytes.is_empty() {
                Err(crate::Code::Frame)
            } else {
                Ok(None)
            };
        };
        if ended && size.get() > reader.left() as u64 {
            return Err(crate::Code::Frame);
        }
        Ok(Some(Self {
            kind: kind.get().into(),
            size: size.get(),
            width: bytes.len() - reader.left(),
        }))
    }

    /// the frame from end to end, if the window can hold it
    pub(crate) const fn whole(&self) -> Option<usize> {
        let whole = self.size.saturating_add(self.width as u64);
        if whole > Self::WINDOW as u64 {
            return None;
        }
        Some(whole as usize)
    }
}

/// is all of it behind us?
pub(crate) fn skip(input: &mut io::Input<'_>, left: &mut u64, ended: bool) -> crate::Result<bool> {
    let size = (*left).min(input.bytes().len() as u64);
    input.take(size as usize);
    *left -= size;
    if *left != 0 && ended {
        return Err(crate::Code::Frame);
    }
    Ok(*left == 0)
}
