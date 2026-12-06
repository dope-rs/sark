use std::num::NonZero;

use o3::alloc;
use sark_http::uri::target;

use crate::OriginError;

mod sealed;
pub(crate) use sealed::Registry;
pub use sealed::entries::{Authority, Index, Key};

const MAX_AUTHORITY_LEN: usize = 1024;
const _: () = assert!(MAX_AUTHORITY_LEN <= u16::MAX as usize);

#[derive(Clone, Copy, Debug)]
pub enum BuildError {
    BucketCapacity { capacity: NonZero<u32> },
    Allocation(alloc::Error),
}

pub(super) fn port(uri: &target::Target) -> Result<u16, OriginError> {
    match uri.scheme_str() {
        Some(scheme) if scheme.eq_ignore_ascii_case("http") => {}
        Some(scheme) if scheme.eq_ignore_ascii_case("https") => {
            return Err(OriginError::HttpsRequiresTls);
        }
        Some(_) => {
            return Err(OriginError::UnsupportedScheme);
        }
        None => {
            return Err(OriginError::MissingScheme);
        }
    }
    if uri.authority().len() > MAX_AUTHORITY_LEN {
        return Err(OriginError::AuthorityTooLong);
    }
    Ok(uri
        .parts()
        .try_port_u16()
        .map_err(OriginError::Port)?
        .unwrap_or(80))
}

pub(super) fn hash(host: &str, port: u16) -> u32 {
    let mut hash = 0x811c_9dc5_u32;
    let bytes = host
        .bytes()
        .map(|byte| byte.to_ascii_lowercase())
        .chain([0])
        .chain(port.to_be_bytes());
    for byte in bytes {
        hash ^= u32::from(byte);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}
