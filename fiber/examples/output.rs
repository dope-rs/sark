use std::{
    fmt,
    fs::File,
    io::{self, Write as _},
    os::fd::AsFd as _,
};

use dope::core::{BranchError, client::provider, dope_sys::io::reactor::event::Report};

/// Native failure with its first output error, or output failure after a successful run.
type Error = BranchError<Option<io::Error>, io::Error>;

#[derive(Debug, Default)]
pub(super) struct Output {
    error: Option<io::Error>,
}

use dope::core::dope_sys::table::token::host;
use dope::core::driver::retained::flight::Arena;

impl Report for Output {
    type Event = <Arena as host::raw::Drain>::Reported;

    fn report(&mut self, event: Self::Event) {
        self.write(format_args!("reclaimed completion: {event:?}"));
    }
}

impl Output {
    pub(super) fn finish<B: fmt::Debug, T, E: fmt::Debug, X: fmt::Debug, Q>(
        &mut self,
        result: Result<T, provider::Failure<'_, B, T, E, X, Q>>,
    ) -> Result<T, Error> {
        match result {
            Ok(value) => match self.error.take() {
                Some(error) => Err(BranchError::Second(error)),
                None => Ok(value),
            },
            Err(error) => {
                let error = error.diagnostic();
                let cause = error.cause;
                self.write(format_args!("worker failure: {cause:?}"));
                match cause {
                    provider::Cause::Session(_)
                    | provider::Cause::Close {
                        retained: Err(BranchError::Second(_)),
                        ..
                    } => {
                        if let Some(Err(cause)) = error.output {
                            self.write(format_args!("worker execution: {cause:?}"));
                        }
                    }
                    _ => {}
                }
                Err(BranchError::First(self.error.take()))
            }
        }
    }

    fn write(&mut self, message: fmt::Arguments<'_>) {
        if let Err(error) = Self::try_write(message) {
            self.error.get_or_insert(error);
        }
    }

    pub(super) fn try_write(message: fmt::Arguments<'_>) -> io::Result<()> {
        let mut stderr = File::from(io::stderr().as_fd().try_clone_to_owned()?);
        writeln!(stderr, "{message}")
    }
}
