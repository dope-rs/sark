//! Echo over the real server event loop, exercising the zero-copy
//! recv fast path (`ChunkSource`): batched, large, fragmented and split writes.

use std::{cell::Cell, convert::Infallible, net::SocketAddr, ops};

pub const OPENING: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";

use dope::{
    core::{
        BranchError,
        driver::route::{FrameworkTag, Tag, kind},
        io::socket::Backlog,
    },
    manifold::app::env::quota,
};
use dope_test::{
    alloc::{Activity, Tracker},
    harness::{scenario::run, server},
    reclaim,
};
use o3::alloc;
use sark_ws::{
    frame,
    server::{Config, Error, Message, Response, app::Sink},
};

use crate::common::server::{Build, Plan};

#[derive(Debug)]
pub enum Failure {
    Build(Build),
    Activity(Activity),
    Handler(Error),
    Reclaim(reclaim::Error),
    Retired(Vec<crate::common::Reported>),
    Calls { expected: usize, actual: usize },
}

pub struct Echo<'a> {
    pub calls: &'a Cell<usize>,
    pub repeat: Option<&'a [u8]>,
    pub activity: &'a dyn Fn(Activity),
    pub failed: &'a dyn Fn(Error),
}

impl<'a> Echo<'a> {
    const HEAD: &[u8] = OPENING.split_at(OPENING.len() - 2).0;

    pub fn with_headers(fields: &[u8]) -> Vec<u8> {
        [Self::HEAD, fields, b"\r\n"].concat()
    }

    /// Pads a complete opening to 16 KiB plus `extra`, keeping every field below 8 KiB.
    pub fn try_padded(extra: u8) -> Result<Vec<u8>, alloc::Error> {
        let length = 16 * 1024 + usize::from(extra);
        let mut request = Vec::new();
        alloc::VecExt::try_reserve(&mut request, length)?;
        request.extend_from_slice(Self::HEAD);
        for _ in 0..3 {
            request.extend_from_slice(b"X-Padding: ");
            request.extend_from_slice(&[b'a'; 4096]);
            request.extend_from_slice(b"\r\n");
        }
        request.extend_from_slice(b"X-Padding: ");
        request.resize(length - 4, b'a');
        request.extend_from_slice(b"\r\n\r\n");
        Ok(request)
    }

    pub fn config(bind: SocketAddr) -> Config {
        Config {
            bind,
            max_connections: 16,
            per_ip: Some(quota::PerIp::fixed::<8>()),
            backlog: Backlog::fixed::<16>(),
            path: "/".into(),
            max_frame_payload: 16 * 1024 * 1024,
            max_message_size: 16 * 1024 * 1024,
        }
    }

    pub fn run(
        expected: usize,
        repeat: Option<&[u8]>,
        limit: Option<usize>,
        client: impl FnOnce(SocketAddr),
    ) -> Result<(), BranchError<server::Error, run::Error<Infallible>>> {
        server::Pair::bind()
            .map_err(BranchError::First)?
            .check(
                move |ctx, bound| {
                    let calls = Cell::new(0);
                    let failed = Cell::new(None);
                    let activity = |usage| {
                        if usage != Activity::default() {
                            failed.set(failed.take().or(Some(Failure::Activity(usage))));
                        }
                    };
                    let sink = Echo {
                        calls: &calls,
                        repeat,
                        activity: &activity,
                        failed: &|error| {
                            if !matches!(&error, Error::Open(_))
                                && !matches!(&error, Error::Frame(cause)
                                    if matches!(cause.close_code(), 1002 | 1007 | 1009))
                            {
                                failed.set(failed.take().or(Some(Failure::Handler(error))));
                            }
                        },
                    };
                    let mut config = Echo::config(bound.local_addr());
                    if let Some(limit) = limit {
                        config.max_message_size = limit;
                    }
                    let (plan, app) = Plan::try_new(config, sink).map_err(Failure::Build)?;
                    let mut reports = reclaim::Reports::new(
                        plan.layout(),
                        [<FrameworkTag<kind::Any> as Tag>::ROUTE],
                    );
                    plan.run(
                        app,
                        bound,
                        ctx,
                        |app, wait| app.drive_until(wait).map(|_| ()),
                        &mut reports,
                        |native| {
                            assert!(matches!(&native, Ok(Ok((Ok(Ok(())), None)))), "{native:?}")
                        },
                    );
                    if let Some(error) = failed.take() {
                        return Err(error);
                    }
                    let events = reports.into_events().map_err(Failure::Reclaim)?;
                    if !events.is_empty() {
                        return Err(Failure::Retired(events));
                    }
                    if calls.get() != expected {
                        return Err(Failure::Calls {
                            expected,
                            actual: calls.get(),
                        });
                    }
                    Ok(())
                },
                client,
                |result| assert!(result.is_ok(), "echo server: {result:?}"),
            )
            .map_err(BranchError::Second)
    }
}

impl Sink for Echo<'_> {
    fn capacity(&self, payload: usize) -> Result<usize, Error> {
        let length = self.repeat.map_or(payload, <[u8]>::len);
        Ok(frame::Plan::new(0x2, true, length, false)?.wire_len())
    }

    fn message(
        &self,
        msg: Message<'_>,
        resp: &mut Response<'_>,
    ) -> Result<ops::ControlFlow<()>, Error> {
        self.calls.set(self.calls.get() + 1);
        let (result, activity) = Tracker::activity(|| match (self.repeat, msg) {
            (Some(bytes), _) => resp.try_binary(bytes),
            (None, Message::Text(text)) => resp.try_text(text),
            (None, Message::Binary(bytes)) => resp.try_binary(bytes),
        });
        (self.activity)(activity);
        result?;
        Ok(ops::ControlFlow::Continue(()))
    }

    fn failed(&self, error: Error) {
        (self.failed)(error);
    }
}

pub struct Closing<'a> {
    pub echo: Echo<'a>,
}

impl Sink for Closing<'_> {
    fn capacity(&self, payload: usize) -> Result<usize, Error> {
        self.echo.capacity(payload)
    }

    fn message(
        &self,
        msg: Message<'_>,
        resp: &mut Response<'_>,
    ) -> Result<ops::ControlFlow<()>, Error> {
        self.echo
            .message(msg, resp)
            .map(|_| ops::ControlFlow::Break(()))
    }

    fn failed(&self, error: Error) {
        self.echo.failed(error);
    }
}
