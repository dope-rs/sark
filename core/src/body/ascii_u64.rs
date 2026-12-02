use sark_http::field::text::{Ascii, IntError};

#[derive(Clone, Copy, Debug)]
pub struct AsciiU64 {
    value: Result<u64, IntError>,
}

#[derive(Clone, Copy, Debug)]
pub struct Ready {
    value: Result<u64, IntError>,
}

impl AsciiU64 {
    pub const fn new() -> Self {
        Self {
            value: Err(IntError::Empty),
        }
    }

    pub fn push(&mut self, fragment: &[u8]) {
        self.value = Ascii::new(fragment).extend_u64(self.value);
    }

    pub(in crate::body) fn into_ready(self) -> Ready {
        Ready { value: self.value }
    }
}

impl Default for AsciiU64 {
    fn default() -> Self {
        Self::new()
    }
}

impl Ready {
    pub fn into_result(self) -> Result<u64, IntError> {
        self.value
    }
}
