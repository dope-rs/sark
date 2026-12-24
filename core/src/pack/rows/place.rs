/// where a text lies, in a pad or among the fixed rows
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Place {
    at: u16,
    size: u16,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Field {
    pub(super) name: Place,
    pub(crate) value: Place,
}

impl Place {
    pub(super) const OWN: usize = 60 << 10;

    pub(super) const fn new(at: usize, size: usize) -> Self {
        Self {
            at: at as u16,
            size: size as u16,
        }
    }

    pub(super) const fn size(self) -> usize {
        self.size as usize
    }

    pub(super) const fn is_fixed(self) -> bool {
        self.at as usize >= Self::OWN
    }

    pub(crate) fn of(self, text: &[u8]) -> &[u8] {
        use crate::pack::rows::statics::TEXT;
        let (text, at) = match usize::from(self.at).checked_sub(Self::OWN) {
            None => (text, usize::from(self.at)),
            Some(at) => (TEXT.as_slice(), at),
        };
        let rest = text.get(at..).unwrap_or_default();
        rest.get(..self.size()).unwrap_or_default()
    }
}
