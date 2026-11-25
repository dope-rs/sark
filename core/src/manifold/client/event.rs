use std::fmt;

/// Carrier failure class visible above a wire implementation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Blocked,
    Unavailable,
    Capacity,
    Protocol,
}

/// Classifies a carrier failure without consuming its exact cause.
pub trait Classify: fmt::Debug {
    fn kind(&self) -> Error;
}

/// Semantic reason for retiring one request stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reset {
    Cancelled,
    Refused,
    Internal,
    Other,
    /// Carrier reports exhausted bandwidth.
    ResourceExhausted,
    /// Carrier reports insufficient protocol security.
    InadequateSecurity,
}

/// Peer connection shutdown classification.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Shutdown {
    Clean,
    Failed,
}

const _: () = assert!(core::mem::size_of::<Shutdown>() == core::mem::size_of::<bool>());
const _: () = assert!(core::mem::align_of::<Shutdown>() == core::mem::align_of::<bool>());

