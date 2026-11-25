use std::{
    cell::Cell,
    fmt,
    fs::File,
    io::{self, Write as _},
    os::fd::AsFd as _,
};

use dope::core::{BranchError, io::Reclaimed};

/// Native failure with its first output error, or output failure after a successful run.
pub(super) type Error = BranchError<Option<io::Error>, io::Error>;

pub(super) fn finish_run<I: fmt::Debug, O, T, Q>(
    result: sark_fiber::server::Outcome<'_, I, O, T, Q>,
    output: &Cell<Option<io::Error>>,
) -> Result<T, Error> {
    use dope::{core::driver::life::domain, runtime::topology::lending};
    match result {
        Ok(Ok(Ok(value))) => return match output.take() {
            Some(error) => Err(BranchError::Second(error)),
            None => Ok(value),
        },
        Ok(Ok(Err(error))) => report(output, format_args!("worker execution: {error:?}")),
        Ok(Err(lending::Error::Build(cause))) => {
            report(output, format_args!("worker construction: {cause:?}"));
        }
        Ok(Err(lending::Error::Run(cause))) => {
            report(output, format_args!("worker session: {:?}", cause.cause()));
            if let Some(Err(error)) = cause.output() {
                report(output, format_args!("worker execution: {error:?}"));
            }
        }
        Err(BranchError::First(error)) => {
            report(output, format_args!("worker runtime: {:?}", error.cause.kind()));
        }
        Err(BranchError::Second(error)) => match &error {
            domain::Error::Storage(never) => match *never {},
            domain::Error::Close(state) => {
                let result = state.result().as_ref().map(|result| match result {
                    Ok(output) => Ok(output.as_ref().map(|_| ())),
                    Err(lending::Error::Build(cause)) => Err(BranchError::First(cause)),
                    Err(lending::Error::Run(cause)) => Err(BranchError::Second(cause.cause())),
                });
                report(output, format_args!(
                    "worker close: result={result:?}, failure={:?}", state.failure(),
                ));
            }
        },
    }
    Err(BranchError::First(output.take()))
}

pub(super) fn observe(
    output: &Cell<Option<io::Error>>,
) -> impl FnMut(Reclaimed) + '_ {
    move |completion| report(output, format_args!("reclaimed completion: {completion:?}"))
}

fn report(output: &Cell<Option<io::Error>>, message: fmt::Arguments<'_>) {
    if let Err(error) = write(message) {
        output.set(output.take().or(Some(error)));
    }
}

pub(super) fn write(message: fmt::Arguments<'_>) -> io::Result<()> {
    let mut stderr = File::from(io::stderr().as_fd().try_clone_to_owned()?);
    writeln!(stderr, "{message}")
}

