use std::{
    io,
    marker::PhantomData,
    net::SocketAddr,
    os::fd::{AsFd as _, FromRawFd as _, OwnedFd, RawFd},
};

use dope::core::{
    Backend, BranchError, Errno,
    dope_sys::io::{
        file::Entries,
        socket::{addr, option::Source as _},
    },
    driver,
    io::socket::View,
};

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(driver = 'd)]
pub struct Listeners<'d, A, B> {
    #[pin]
    #[app]
    first: A,
    #[pin]
    #[app]
    second: B,
    #[dispatcher(state)]
    driver: PhantomData<driver::Reference<'d>>,
}

impl<'d, A, B> Listeners<'d, A, B> {
    pub fn new(first: A, second: B) -> Self {
        Self {
            first,
            second,
            driver: PhantomData,
        }
    }
}

unsafe extern "C" {
    fn dup(fd: RawFd) -> RawFd;
}

pub trait Listener {
    fn try_dup(&mut self, address: SocketAddr) -> Result<OwnedFd, BranchError<Errno, io::Error>>;
}

impl Listener for Entries<'_, Backend> {
    fn try_dup(&mut self, address: SocketAddr) -> Result<OwnedFd, BranchError<Errno, io::Error>> {
        while let Some(entry) = self.try_next().map_err(BranchError::First)? {
            let Some(number) = entry
                .name
                .to_str()
                .ok()
                .and_then(|name| name.parse::<RawFd>().ok())
            else {
                continue;
            };
            // SAFETY: dup accepts a descriptor number and either returns a fresh owner
            // or rejects it. No borrow of a concurrently closing candidate is forged.
            let copied = unsafe { dup(number) };
            if copied < 0 {
                let error = io::Error::last_os_error();
                if error.raw_os_error() == Some(Errno::BAD_DESCRIPTOR.code().get()) {
                    continue;
                }
                return Err(BranchError::Second(error));
            }
            // SAFETY: this is the unique owner returned by the successful dup above.
            let copied = unsafe { OwnedFd::from_raw_fd(copied) };
            let local = View::local(copied.as_fd(), &mut addr::Storage::empty())
                .ok()
                .and_then(|local| local.into_std().ok());
            if local == Some(address) && Backend::is_listening(copied.as_fd()).unwrap_or(false) {
                return Ok(copied);
            }
        }
        Err(BranchError::Second(io::Error::new(
            io::ErrorKind::NotFound,
            "bound listener",
        )))
    }
}
