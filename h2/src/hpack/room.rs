/// so many rows of a table, and so many bytes: 32, a name and a value for each, RFC 7541 4.1
#[derive(Clone, Copy, Default)]
pub(crate) struct Room {
    rows: u8,
    bytes: u16,
}

impl Room {
    /// a line `date`
    pub(super) const DATE: Self = Self::row(32 + 4 + 29);
    /// a line `content-length` below 65,536
    pub(super) const SIZE: Self = Self::row(32 + 14 + 5);
    /// a line `etag`
    pub(super) const TAG: Self = Self::row(32 + 4 + 18);
    /// a line `last-modified`
    pub(super) const TIME: Self = Self::row(32 + 13 + 29);

    pub(super) const fn row(bytes: u16) -> Self {
        Self { rows: 1, bytes }
    }

    /// a table of so many bytes; as many rows as one byte each names
    pub(super) const fn table(bytes: u16) -> Self {
        const ROWS: u8 = 64;
        const _: () = assert!(ROWS + 61 < 127);
        Self { rows: ROWS, bytes }
    }

    /// what the next eight dates take, a quarter of a table at the most
    pub(super) fn dates(self) -> Self {
        Self {
            rows: 8 * Self::DATE.rows,
            bytes: (8 * Self::DATE.bytes).min(self.bytes / 4),
        }
    }

    pub(super) const fn can_hold(self, other: Self) -> bool {
        other.rows <= self.rows && other.bytes <= self.bytes
    }

    pub(super) const fn and(self, other: Self) -> Self {
        Self {
            rows: self.rows + other.rows,
            bytes: self.bytes + other.bytes,
        }
    }

    /// what is left without that, nothing if that is more
    pub(super) const fn less(self, other: Self) -> Self {
        Self {
            rows: self.rows.saturating_sub(other.rows),
            bytes: self.bytes.saturating_sub(other.bytes),
        }
    }

    pub(super) fn least(self, other: Self) -> Self {
        Self {
            rows: self.rows.min(other.rows),
            bytes: self.bytes.min(other.bytes),
        }
    }
}
