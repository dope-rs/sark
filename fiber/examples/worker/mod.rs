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

pub(super) fn finish_run<I: fmt::Debug, O, T, Q: executor::Startup>(
    result: sark_fiber::server::Outcome<'_, I, O, T, Q>,
    output: &mut Output,
) -> Result<T, Error>
where
    Q::Error: fmt::Debug,
{
    use dope::{core::driver::life::domain, core::topology::lending};
    match result {
        Ok(Ok(Ok(value))) => return match output.error.take() {
            Some(error) => Err(BranchError::Second(error)),
            None => Ok(value),
        },
        Ok(Ok(Err(error))) => output.write(format_args!("worker execution: {error:?}")),
        Ok(Err(lending::Error::Build(cause))) => {
            output.write(format_args!("worker construction: {cause:?}"));
        }
        Ok(Err(lending::Error::Run(cause))) => {
            output.write(format_args!("worker session: {:?}", cause.cause()));
            if let Some(Err(error)) = cause.output() {
                output.write(format_args!("worker execution: {error:?}"));
            }
        }
        Err(BranchError::First(error)) => {
            output.write(format_args!("worker runtime: {:?}", error.cause.kind()));
        }
        Err(BranchError::Second(error)) => match &error {
            domain::Error::Storage(never) => match *never {},
            domain::Error::Close(state) => {
                let result = state.result().as_ref().map(|result| match result {
                    Ok(output) => Ok(output.as_ref().map(|_| ())),
                    Err(lending::Error::Build(cause)) => Err(BranchError::First(cause)),
                    Err(lending::Error::Run(cause)) => Err(BranchError::Second(cause.cause())),
                });
                output.write(format_args!(
                    "worker close: result={result:?}, failure={:?}", state.failure(),
                ));
            }
        },
    }
    Err(BranchError::First(output.error.take()))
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

