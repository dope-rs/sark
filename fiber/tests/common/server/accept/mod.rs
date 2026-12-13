mod sealed;

use std::{
    io,
    marker::PhantomData,
    os::fd::{AsFd as _, OwnedFd, RawFd},
};

use dope::core::{
    Backend, Errno,
    dope_sys::io::{
        file::{Dir, OpenError},
        socket::{addr, option::Source as _},
    },
    driver,
    io::socket::{Listener, View},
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

impl<A, B> Listeners<'_, A, B> {
    pub fn new(first: A, second: B) -> Self {
        Self {
            first,
            second,
            driver: PhantomData,
        }
    }
}

#[derive(Debug)]
pub enum Error {
    Open(OpenError<Errno>),
    Read(Errno),
    Duplicate(io::Error),
    Missing,
}

pub trait Fault {
    fn try_dup(&self) -> Result<OwnedFd, Error>;
}

impl Fault for Listener {
    fn try_dup(&self) -> Result<OwnedFd, Error> {
        let address = self.local_addr();
        let mut fds = Dir::<Backend>::open(c"/proc/self/fd").map_err(Error::Open)?;
        let (_, mut entries) = fds.entries();
        while let Some(entry) = entries.try_next().map_err(Error::Read)? {
            let Some(number) = entry
                .name
                .to_str()
                .ok()
                .and_then(|name| name.parse::<RawFd>().ok())
            else {
                continue;
            };
            let Some(copied) = sealed::dup(number) else {
                let error = io::Error::last_os_error();
                if error.raw_os_error() == Some(Errno::BAD_DESCRIPTOR.code().get()) {
                    continue;
                }
                return Err(Error::Duplicate(error));
            };
            let local = View::local(copied.as_fd(), &mut addr::Storage::empty())
                .ok()
                .and_then(|local| local.into_std().ok());
            if local == Some(address) && Backend::is_listening(copied.as_fd()).unwrap_or(false) {
                return Ok(copied);
            }
        }
        Err(Error::Missing)
    }
}
