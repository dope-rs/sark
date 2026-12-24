//! what `#[sark::routes]` writes for a page that runs by the clock

use crate::{host, run};
use dope::timer;
use dope_manifold::{log, worker};
use std::fmt;

pub trait Every<'d>: run::Server {
    type Jobs<N: worker::Nat>: worker::Kinds<'d, N, Host = host::Base<'d, Self>>;

    fn every<N: worker::Nat>(&'d self, host: &mut host::Base<'d, Self>) -> Self::Jobs<N>;
}

#[diagnostic::on_unimplemented(
    message = "a periodic job returns nothing or a `Result`, not `{Self}`",
    label = "the error of a `Result` goes to the log"
)]
pub trait Outcome {
    fn told<L: log::Log>(self, name: &str);
}

impl Outcome for () {
    fn told<L: log::Log>(self, _: &str) {}
}

impl<T, E: fmt::Display> Outcome for Result<T, E> {
    fn told<L: log::Log>(self, name: &str) {
        if let Err(cause) = self {
            L::error(format_args!("{name}: {cause}"));
        }
    }
}

/// a period in seconds
pub struct Span(pub u32);

impl Span {
    pub const fn get(self) -> timer::Span {
        assert!(self.0 > 0, "a period is a second or longer");
        timer::Span::ms(self.0 as u64 * 1000)
    }
}
