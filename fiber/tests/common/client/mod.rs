use dope::core::dope_sys::io::reactor::event::{Reclaimed, Report};
use dope_test::reclaim::{self, Reports};

pub struct Shutdown;

impl Shutdown {
    pub fn try_observe(mut self, reports: Reports<1>) -> Result<(), reclaim::Error> {
        for event in reports.into_events()? {
            self.report(event);
        }
        Ok(())
    }
}

impl Report for Shutdown {
    type Event = crate::common::Reported;

    fn report(&mut self, event: crate::common::Reported) {
        std::assert_matches!(event, Reclaimed::Shutdown);
    }
}

pub struct Sockets;

impl Report for Sockets {
    type Event = crate::common::Reported;

    fn report(&mut self, event: crate::common::Reported) {
        std::assert_matches!(
            event,
            Reclaimed::Shutdown
                | Reclaimed::Socket {
                    result: Ok(()),
                    close: None,
                    ..
                }
        );
    }
}

pub mod config;

pub mod gzip;

pub mod response;

pub mod pool;

pub mod routes;

pub mod retry;

pub mod tls;

pub struct Cause<'a>(pub &'a str);

pub mod runtime;
