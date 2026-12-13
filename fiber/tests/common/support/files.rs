use crate::common::Grant;
use crate::common::Probe as _;
use dope::core::{
    dope_sys::io::reactor::event::Report,
    driver::settings,
    executor::{self, session},
};
use dope_fiber::task;
use dope_test::turn;
use o3::base::cell::region::Seed;
use sark_core::http::payload::response::dispatch::chunk::Chunk;
use sark_fiber::files::{CHUNK_BYTES, Error};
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
}

impl Profile {
    pub fn grants(root: Seed<'_, ((), ())>) -> (Grant<'_, 0>, Grant<'_, 12>) {
        let (next, http) = root.split().1.split();
        let next = next.split().0.split().0.split().0.split().0;
        let next = next.split().0.split().0.split().0.split().0;
        let (_, files) = next.split().0.split().0.split().0.split();
        (http.rank(), files.rank())
    }

    pub fn check<'d>(
        app: &mut session::App<
            '_,
            '_,
            'd,
            impl executor::raw::App<'d>,
            impl Report<Event = crate::common::Reported>,
            impl executor::Startup,
        >,
        body: Option<impl task::Stream<'d, Item = Result<Chunk<'d>, Error>>>,
        expected: Result<&[u8], Error>,
    ) -> Result<(), turn::Run> {
        let mut rest = expected.as_ref().ok().copied();
        if let Some(body) = body {
            let mut body = pin!(task::Task::new(body));
            while let Some(result) = turn::TEST.try_run(
                app,
                task::PollFn::admitted(|admit| admit.poll_next(body.as_mut()).0),
            )? {
                match result {
                    Ok(chunk) => {
                        rest = rest.and_then(|tail| tail.strip_prefix(chunk.owner().as_ref()))
                    }
                    Err(cause) => {
                        assert_eq!(expected, Err(cause));
                        return Ok(());
                    }
                }
            }
        }
        assert_eq!(rest, Some(b"".as_slice()));
        Ok(())
    }
}
