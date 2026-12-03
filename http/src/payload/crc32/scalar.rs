//! No CPU on this target admits an accelerated backend.

/// Uninhabited: no admitted backend exists, so folding uses the table default.
#[derive(Clone, Debug)]
pub(super) enum Enabled {}

impl Enabled {
    pub(super) fn admit() -> Option<Self> {
        None
    }

    pub(super) fn update(&self, _value: u32, _bytes: &[u8]) -> u32 {
        match *self {}
    }
}
