use std::{
    convert, fmt, io,
    process::{ExitCode, Termination},
};

use ::dope::core::platform::affinity;
use dope::runtime::process::failure::{create, execute};

use crate::output::Output;

pub(super) enum Error<C, W> {
    Config(C),
    Input(clap::Error),
    Output(io::Error),
    Affinity(affinity::Error),
    Create(create::Error),
    Run(execute::Error<convert::Infallible, W>),
}

impl<C, W> From<C> for Error<C, W> {
    fn from(error: C) -> Self {
        Self::Config(error)
    }
}

impl<C: fmt::Debug, W: fmt::Debug> Error<C, W> {
    fn try_report(self) -> io::Result<ExitCode> {
        match self {
            Self::Config(error) => Output::try_write(format_args!("configuration: {error:?}"))?,
            Self::Input(error) => {
                error.print()?;
                return Ok(ExitCode::from(error.exit_code() as u8));
            }
            Self::Output(error) => Output::try_write(format_args!("output: {error}"))?,
            Self::Affinity(error) => Output::try_write(format_args!("CPU affinity: {error:?}"))?,
            Self::Create(error) => Output::try_write(format_args!("process creation: {error:?}"))?,
            Self::Run(error) => Output::try_write(format_args!("process: {error:?}"))?,
        }
        Ok(ExitCode::FAILURE)
    }
}

impl<C: fmt::Debug, W: fmt::Debug> Termination for Error<C, W> {
    fn report(self) -> ExitCode {
        self.try_report().unwrap_or(ExitCode::FAILURE)
    }
}
