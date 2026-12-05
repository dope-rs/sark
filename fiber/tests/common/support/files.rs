use dope::core::{
    dope_sys::{io::reactor::event::Report, table::token::host::Flight},
    driver::{retained::flight::Complete, settings},
    executor::{self, session, task},
};
use dope_test::fibers;
use sark_fiber::files::{Body, CHUNK_BYTES, Error};
use std::pin::pin;

pub const ORIGINAL: &[u8] = &[b'a'; CHUNK_BYTES + 3];
pub const REPLACEMENT: &[u8] = b"new";
pub const TRUNCATED: &[u8] = b"n";
pub const EMPTY: &[u8] = b"";

pub struct Profile;

impl settings::Profile for Profile {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<64, 128>();
    const SCHEDULER: settings::Schedule = settings::Schedule::fixed::<16, 1>();
    const RECEIVE: settings::Receive = settings::Receive::fixed::<2, 4096>();
    const RESIDENT_DOMAINS: settings::Domain = settings::Domain::ONE;
}

impl Profile {
    pub fn collect<'d>(
        app: &mut session::App<
            '_,
            '_,
            'd,
            impl executor::raw::App<'d>,
            impl Report<Event = <Complete<'d> as Flight>::Reported>,
            impl executor::Startup,
        >,
        body: Option<Body<'_, 'd>>,
    ) -> Result<Result<Vec<u8>, Error>, fibers::Run> {
        let mut bytes = Vec::new();
        if let Some(body) = body {
            let mut body = pin!(task::Task::new(body));
            while let Some(result) = fibers::TEST.try_run(
                app,
                task::PollFn::admitted(|admit| admit.poll_next(body.as_mut()).0),
            )? {
                match result {
                    Ok(chunk) => bytes.extend_from_slice(chunk.owner().as_ref()),
                    Err(cause) => return Ok(Err(cause)),
                }
            }
        }
        Ok(Ok(bytes))
    }
}
