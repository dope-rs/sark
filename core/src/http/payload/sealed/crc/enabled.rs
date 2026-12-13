use crate::http::payload::sealed::crc::Kernel;
use dope_core::Backend;

#[derive(Clone, Debug)]
pub(super) struct Enabled(Kernel);

impl Enabled {
    pub(super) fn admit() -> Option<Self> {
        let kernel = Kernel::AVAILABLE?;
        match Backend::try_crc32() {
            Ok(true) => Some(Self(kernel)),
            Ok(false) | Err(_) => None,
        }
    }
}
