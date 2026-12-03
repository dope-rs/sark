use dope::core::io::Reclaimed;

pub struct Shutdown;

impl dope::core::io::Report for Shutdown {
    fn report(&mut self, event: Reclaimed) {
        std::assert_matches!(event, Reclaimed::Shutdown);
    }
}

pub struct SocketReclaimed;

impl dope::core::io::Report for SocketReclaimed {
    fn report(&mut self, event: Reclaimed) {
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
