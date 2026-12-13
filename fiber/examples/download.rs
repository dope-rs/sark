use std::{
    convert, fmt, io,
    ops::Range,
    process::{ExitCode, Termination},
    str,
    task::Poll,
};

use dope::core::{BranchError, platform::affinity::Cpu};
use dope_fiber::task::{self, context::PollCall};

mod error;
use error::Error;
pub mod input;
mod listener;
use sark_fiber::run::Log;

use dope::runtime::process;
use o3::buffer::{
    storage,
    write::{Sink as _, consume},
};
use sark::core::http::payload::response::{
    dispatch::{Stream, chunk},
    headers::Application,
};
use sark_core::{
    http::field::{self, Value},
    literal,
};

#[sark::request]
struct Request {
    #[path]
    pub n: storage::Shared,
}

use listener::CONNECTIONS;

struct Chunks(Range<usize>);

type LineError<'d> = BranchError<storage::BuildError<consume::Error>, chunk::Empty<'d>>;

fn line<'d>(index: usize) -> Result<chunk::Chunk<'d>, LineError<'d>> {
    let mut digits = fmt::NumBuffer::new();
    let digits = index.format_into(&mut digits).as_bytes();
    let mut owner = storage::Owned::try_with(b"chunk \n".len() + digits.len())
        .map_err(storage::BuildError::from)
        .map_err(BranchError::First)?;
    owner
        .write_slices([b"chunk ", digits, b"\n"])
        .map_err(storage::BuildError::Build)
        .map_err(BranchError::First)?;
    chunk::Chunk::try_new(owner.freeze().into()).map_err(BranchError::Second)
}

impl<'d> task::Stream<'d> for Chunks {
    type Item = Result<chunk::Chunk<'d>, LineError<'d>>;

    fn is_final(&self) -> bool {
        self.0.is_empty()
    }

    fn poll_next(call: PollCall<'_, '_, 'd, Self>) -> Poll<Option<Self::Item>> {
        Poll::Ready(call.into_fiber().get_mut().0.next().map(line))
    }
}

#[sark::handler]
fn download(request: Request) -> Stream<Chunks, [field::Entry<'d, Application>; 1]> {
    let count = str::from_utf8(request.n)
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or(10);
    Stream::new(Some(Chunks(0..count))).headers([field::Entry::new(
        sark::header_name!("content-type"),
        literal!(Value::try_bytes(b"text/plain; charset=utf-8")),
    )])
}

sark::define_route! {
    DownloadApp: () => {
        GET "/download/:n" => request(path) stream(capacity = CONNECTIONS) download,
    }
}

fn start() -> Result<(), Error<convert::Infallible, BranchError<Option<io::Error>, io::Error>>> {
    let input::Listener { bind } = input::Listener::try_parse().map_err(Error::Input)?;

    Log::try_write(format_args!(
        "sark download example: GET http://{bind}/download/<n>"
    ))
    .map_err(Error::Output)?;

    let cpus = Cpu::current().map_err(Error::Affinity)?;
    let layout = process::Runtime::pinned(cpus.into_iter().take(1)).map_err(Error::Create)?;
    layout
        .run([listener::plan(bind)], |plan, context| {
            listener::serve::<DownloadApp, _>(plan, context, CONNECTIONS)
        })
        .map_err(Error::Run)
}

fn main() -> ExitCode {
    match start() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => error.report(),
    }
}
