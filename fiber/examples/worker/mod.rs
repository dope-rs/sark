use std::{
    fmt,
    fs::File,
    io::{self, Write as _},
    os::fd::AsFd as _,
};

use dope::core::{BranchError, executor, io::Reclaimed};

/// Native failure with its first output error, or output failure after a successful run.
pub(super) type Error = BranchError<Option<io::Error>, io::Error>;

#[derive(Debug, Default)]
pub(super) struct Output {
    error: Option<io::Error>,
}

pub(super) fn finish_run<O, B: fmt::Debug, T, E: fmt::Debug, Q: executor::Startup>(
    result: Result<T, dope::core::client::provider::Error<O, B, T, E, Q>>,
    mut output: Output,
) -> Result<T, Error>
where
    Q::Error: fmt::Debug,
{
    match result {
        Ok(value) => match output.error {
            Some(error) => Err(BranchError::Second(error)),
            None => Ok(value),
        },
        Err(error) => {
            let cause = error.cause();
            output.write(format_args!("worker failure: {cause:?}"));
            match cause {
                dope::core::client::provider::Cause::Session(_)
                | dope::core::client::provider::Cause::Close {
                    retained: Err(BranchError::Second(_)),
                    ..
                } => {
                    if let Some(Err(cause)) = error.output() {
                        output.write(format_args!("worker execution: {cause:?}"));
                    }
                }
                _ => {}
            }
            Err(BranchError::First(output.error))
        }
    }
}

impl dope::core::io::Report for Output {
    fn report(&mut self, completion: Reclaimed) {
        self.write(format_args!("reclaimed completion: {completion:?}"));
    }
}

impl Output {
    fn write(&mut self, message: fmt::Arguments<'_>) {
        if let Err(error) = write(message) {
            self.error.get_or_insert(error);
        }
    }
}

pub(super) fn write(message: fmt::Arguments<'_>) -> io::Result<()> {
    let mut stderr = File::from(io::stderr().as_fd().try_clone_to_owned()?);
    writeln!(stderr, "{message}")
}
