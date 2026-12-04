use dope::manifold::network::conn::egress::metadata::Queue;
use std::{convert::Infallible, mem, ops::ControlFlow};

use dope::core::driver::{
    self,
    route::Identity,
    schedule::{app::Work, ready},
};
use dope::manifold::{
    app::receive,
    client::{app, close, close::Request as _, conn, session, session::response::work},
    network::{conn::egress, wire},
};
use o3::{
    base::{cell::region, time::Positive},
    buffer::resident,
    mem::quota,
};
use sark_http::h1::head::response;

use crate::{
    exchange::{Reuse, net, request},
    protocol::{
        codec::{Codec, End, chunks, output::Completion, state::Framing},
        response::Event,
    },
    session::{Connector, route::Route},
};

impl<'s, 'd: 's, ID: Identity + 'd, P, O> session::Observation<'d, Self, Reuse, ID>
    for Connector<'s, ID, P, O>
where
    P: Route<'s, 'd, ID>,
    P::Tag: 's,
    P::State: 's,
{
    type Receipt = ();

    fn inbound(
        app: &Self,
        id: conn::Id<'d, ID>,
        _: &Reuse,
        _: Positive,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        app.root
            .protocol()
            .transport
            .pool
            .directory
            .idle_window(id.index().into_usize())
            .map_or(app::Inbound::Quiescent, app::Inbound::Awaiting)
    }
}

impl<'s, 'w, 'd: 's + 'w, ID: Identity + 'd, P, O, W> session::Parser<'w, 'd, W, ID>
    for Connector<'s, ID, P, O>
where
    P: Route<'s, 'd, ID>,
    P::Tag: 's,
    P::State: 's,
    W: wire::Spec + 'd,
{
    fn clear_send(
        &mut self,
        id: conn::Id<'d, ID>,
        _: &Self::ConnState,
        _: close::Reason,
        work: Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        match self
            .root
            .protocol()
            .io
            .retire(id, work, driver.region_token())
        {
            ControlFlow::Break(done) => done,
            ControlFlow::Continue(mut drain) => {
                while let quota::Admission::Item(body) = drain.take() {
                    drop(body);
                }
                drain.finish()
            }
        }
    }

    fn quarantine(
        &self,
        id: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        _: close::Reason,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.root
            .protocol()
            .transport
            .pool
            .begin_close(&mut regions.0, id);
    }

    type Observation = Self;
    type Codec = Codec;
    type Pending = Infallible;

    fn codec(&self) -> &Self::Codec {
        self.root.codec()
    }

    fn decode<A: work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, ID, Self, W>,
        id: conn::Id<'d, ID>,
        budget: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !conn.next(work, false)? {
            return Ok(false);
        }
        let codec = &self.root.protocol().codec;
        let limit = conn.limit();
        let mut current = None;
        let (storage, state, _, _) = conn.parts();
        let data = match mem::replace(&mut state.framing, Framing::Head) {
            Framing::Head => {
                if storage.head.is_none() && !storage.source.as_ref().is_empty() {
                    let pool = &self.root.protocol().transport.pool;
                    let found = pool.directory.try_current(id);
                    let request = found.as_ref().ok().and_then(|current| {
                        pool.lane(current.position())
                            .front_tag(driver.region_token())
                            .copied()
                            .map(request::Kind::transition)
                    });
                    current = Some(found);
                    if let Some(request) = request {
                        storage.head =
                            Some(response::raw::State::new(request, codec.limits().head()));
                    }
                }
                let (consumed, parts, fields) = match codec.read_head(storage, budget) {
                    Ok(Some(head)) => head,
                    Ok(None) => {
                        conn.direct();
                        return conn.wait(None);
                    }
                    Err(error) => {
                        self.reject(conn, &mut current, id, close, driver, error);
                        return Ok(false);
                    }
                };
                let current = match self.current(&mut current, id) {
                    Ok(current) => current,
                    Err(cause) => {
                        close.request(cause.close());
                        drop(fields);
                        consumed.commit();
                        conn.direct();
                        return Ok(true);
                    }
                };
                let (event, done, control) = match codec.admit_head(state, parts, fields) {
                    Ok((event, done, control)) => (Ok(event), done, control),
                    Err(error) => (Err(error), Completion::Complete, None),
                };
                consumed.commit();
                conn.direct();
                let (_, _, reuse, _) = conn.parts();
                net::publish(
                    self.root,
                    &current,
                    [Some(event)],
                    done,
                    control,
                    reuse,
                    close,
                    driver,
                );
                return Ok(true);
            }
            Framing::Sized { left } => codec.sized(state, &mut storage.source, budget, left),
            Framing::UntilEof { received, content } => codec
                .until_eof(state, &mut storage.source, budget, received, content)
                .map(|data| data.map(|(consumed, data)| (consumed, data, Completion::Pending))),
            Framing::Chunked(chunks) => {
                let (consumed, events, done) = match chunks.read(state, &mut storage.source, budget)
                {
                    Ok(chunks::Next::Wait) => {
                        conn.direct();
                        return conn.wait(None);
                    }
                    Ok(chunks::Next::More(consumed)) => {
                        let more = limit.more(consumed);
                        conn.direct();
                        more?;
                        conn.preserve()?;
                        return Ok(true);
                    }
                    Ok(chunks::Next::Data(consumed, data)) => (
                        consumed,
                        data.map(|data| data.map(|data| Ok(Event::Data(data)))),
                        Completion::Pending,
                    ),
                    Ok(chunks::Next::Done(consumed, data, fields)) => (
                        consumed,
                        [
                            data.map(|data| Ok(Event::Data(data))),
                            fields.map(|fields| Ok(Event::Trailers(fields))),
                        ],
                        Completion::Complete,
                    ),
                    Err(error) => {
                        self.reject(conn, &mut current, id, close, driver, error);
                        return Ok(false);
                    }
                };
                let current = match self.current(&mut current, id) {
                    Ok(current) => current,
                    Err(cause) => {
                        close.request(cause.close());
                        drop(events);
                        consumed.commit();
                        conn.direct();
                        return Ok(true);
                    }
                };
                consumed.commit();
                conn.direct();
                let (_, _, reuse, _) = conn.parts();
                net::publish(
                    self.root, &current, events, done, None, reuse, close, driver,
                );
                return Ok(true);
            }
        };
        let (consumed, data, done) = match data {
            Ok(Some(data)) => data,
            Ok(None) => {
                conn.direct();
                return conn.wait(None);
            }
            Err(error) => {
                self.reject(conn, &mut current, id, close, driver, error);
                return Ok(false);
            }
        };
        let current = match self.current(&mut current, id) {
            Ok(current) => current,
            Err(cause) => {
                close.request(cause.close());
                drop(data);
                consumed.commit();
                conn.direct();
                return Ok(true);
            }
        };
        consumed.commit();
        conn.direct();
        let (_, _, reuse, _) = conn.parts();
        net::publish(
            self.root,
            &current,
            [Some(Ok(Event::Data(data)))],
            done,
            None,
            reuse,
            close,
            driver,
        );
        Ok(true)
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, ID, Self, W>,
        id: conn::Id<'d, ID>,
        budget: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if conn.admit(work).is_pending() {
            return Ok(false);
        }
        let codec = &self.root.protocol().codec;
        let (storage, state, _, _) = conn.parts();
        let mut current = None;
        match codec.end(storage, state, budget) {
            Ok(End::Empty) => {
                conn.clear(codec);
            }
            Ok(End::Complete(data)) => match self.current(&mut current, id) {
                Ok(current) => {
                    conn.clear(codec);
                    let (_, _, reuse, _) = conn.parts();
                    net::publish(
                        self.root,
                        &current,
                        [data.map(|data| Ok(Event::Data(data)))],
                        Completion::Complete,
                        None,
                        reuse,
                        close,
                        driver,
                    );
                }
                Err(cause) => {
                    close.request(cause.close());
                    drop(data);
                    conn.clear(codec);
                }
            },
            Err(error) => match self.fail_current(&mut current, state, id, close) {
                Some(current) => {
                    conn.clear(codec);
                    let (_, _, reuse, _) = conn.parts();
                    net::publish(
                        self.root,
                        &current,
                        [Some(Err(error))],
                        Completion::Complete,
                        None,
                        reuse,
                        close,
                        driver,
                    );
                }
                None => {
                    drop(error);
                    conn.clear(codec);
                }
            },
        }
        Ok(true)
    }
}
