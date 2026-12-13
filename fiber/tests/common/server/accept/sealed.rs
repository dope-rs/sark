use std::os::fd::{OwnedFd, RawFd};

unsafe extern "C" {
    pub(super) safe fn dup(fd: RawFd) -> Option<OwnedFd>;
}
