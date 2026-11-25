use std::{
    convert,
    mem::MaybeUninit,
    ops::Range,
    process::{ExitCode, Termination},
    task::Poll,
};

use dope::core::{BranchError, platform::affinity::Cpu};

mod error;
use error::Error;
pub mod input;
mod listener;
mod worker;

use dope::runtime::process;
use o3::buffer::{
    storage,
    write::{self, Sink as _},
};
use sark::http::payload::response::{
    dispatch::{Stream, chunk},
    headers::Entry,
};
use sark_fiber::{abi, context};
use sark_http::{
    field::{self, Value},
    h1::codec::numbers::Wire as _,
};

#[sark::request]
struct Request {
    #[path]
    pub n: storage::Shared,
}

use listener::CONNECTIONS;

struct Chunks(Range<usize>);

type LineError<'d> = BranchError<storage::BuildError<write::consume::Error>, chunk::Empty<'d>>;

fn line<'d>(index: usize) -> Result<chunk::Chunk<'d>, LineError<'d>> {
    let mut digits = [MaybeUninit::uninit(); 20];
    let digits = index.decimal_uninit(&mut digits);
    let owner = storage::Owned::try_build(b"chunk \n".len() + digits.len(), |out| {
        out.write_slices([b"chunk ", digits, b"\n"])
    })
    .map_err(BranchError::First)?;
    chunk::Chunk::try_new(owner.freeze().into()).map_err(BranchError::Second)
}

impl<'d> abi::Stream<'d> for Chunks {
    type Item = Result<chunk::Chunk<'d>, LineError<'d>>;

    fn poll_next(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Option<Self::Item>> {
        Poll::Ready(call.into_fiber().get_mut().0.next().map(line))
    }
}

#[sark::handler]
fn download(request: Request) -> Stream<Chunks, [Entry<'static>; 1]> {
    let count = std::str::from_utf8(request.n.as_ref())
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or(10);
    Stream::new(Some(Chunks(0..count))).headers([Entry::new(
        sark::header_name!("content-type"),
        field::literal!(Value::try_bytes(b"text/plain; charset=utf-8")),
    )])
}

sark::define_route! {
    DownloadApp: () => {
        GET "/download/:n" => request(path) stream(capacity = CONNECTIONS) download,
    }
}

fn start<'signal>(
    signal: o3::mem::slot::Vacant<'signal, dope::core::platform::signal::Receiver>,
) -> Result<(), Error<'signal, convert::Infallible, listener::Error>> {
    let bind = input::download_bind().map_err(Error::Input)?;

    error::write(format_args!(
        "sark download example: GET http://{bind}/download/<n>"
    ))
    .map_err(Error::Output)?;

    let cpus = Cpu::current().map_err(Error::Affinity)?;
    let layout = process::Layout::pinned(cpus.into_iter().take(1)).map_err(Error::Create)?;
    layout
        .try_assign([listener::plan(bind)])
        .map_err(Error::Create)?
        .run(signal, |plan, context| {
            listener::serve::<DownloadApp, _>(plan, context, CONNECTIONS)
        })
        .map_err(Error::Run)
}

fn main() -> ExitCode {
    let mut signal = std::mem::MaybeUninit::uninit();
    match start(o3::mem::slot::Vacant::new(&mut signal)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => error.report(),
    }
}
