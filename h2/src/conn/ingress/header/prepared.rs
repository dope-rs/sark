use sark_core::{life::session, manifold::stream::Boundary};
use sark_http::field::metadata::section::{
    self, rules,
    state::{
        Selected,
        decode::{Final, Head},
    },
};
use sark_http::field::metadata::{block, hpack::decode};

use crate::{
    conn::{
        event,
        ingress::{events, header, input},
    },
    stream,
};

pub(crate) type Reset<'a, 'd, P, E, R> =
    events::Reset<'a, 'd, Selected<P>, <P as section::Policy>::Block, E, R>;

pub(crate) struct Prepared<
    'a,
    'd,
    P: rules::Policy,
    C: session::Storage,
    E: event::Evidence,
    R: crate::Role,
    H = Final<P, R>,
> {
    pub(in crate::conn) frame: input::Frame<'a, C>,
    pub(in crate::conn) event: events::Vacant<'a, 'd, Selected<P>, P::Block, E, R>,
    pub(in crate::conn) head: H,
    pub(in crate::conn) validation: header::Validation,
}

impl<'a, 'd, P: rules::Policy, C: session::Storage, E: event::Evidence, R: crate::Role>
    Prepared<'a, 'd, P, C, E, R>
{
    pub(in crate::conn::ingress) fn new(
        frame: input::Frame<'a, C>,
        event: events::Vacant<'a, 'd, Selected<P>, P::Block, E, R>,
        head: Final<P, R>,
        admit: decode::Admission,
    ) -> Self {
        let validation = match &head {
            Final::Rejected(rejected) => {
                let (sealed, finished) = rejected.validation();
                header::Validation::new(admit, sealed, finished)
            }
            Final::Initial(..) | Final::Other(..) => {
                header::Validation::new(admit, block::Validation::Valid, block::Validation::Valid)
            }
        };
        Self {
            frame,
            event,
            head,
            validation,
        }
    }
}

impl<'a, 'd, P: rules::Policy, C: session::Storage, E: event::Evidence, R: crate::Role, H>
    Prepared<'a, 'd, P, C, E, R, H>
{
    pub(crate) const fn validation(&self) -> header::Validation {
        self.validation
    }

    pub(crate) fn reject(self) -> Reset<'a, 'd, P, E, R> {
        self.frame.commit();
        let check = match self.validation {
            header::Validation::Valid => None,
            header::Validation::Rejected(cause) => Some(cause),
        };
        events::Reset::new(self.event, check)
    }

    pub(crate) fn discard(self) {
        self.frame.commit();
    }
}

impl<'a, 'd, P: rules::Policy, C: session::Storage, E: event::Evidence, R: crate::Role, T>
    Prepared<'a, 'd, P, C, E, R, Head<P, T>>
{
    pub(crate) fn commit(self, stream: stream::Key, boundary: Boundary)
    where
        event::Event<'d, R, Selected<P>, P::Block, E>: From<(stream::Key, Boundary, Head<P, T>)>,
    {
        self.frame.commit();
        self.event.push_back((stream, boundary, self.head).into());
    }

    pub(crate) fn promise(self, stream: stream::Id, promised: stream::Key) {
        self.frame.commit();
        self.event.push_back(event::Event::PushPromise {
            stream_id: stream,
            promised_stream_id: promised,
            head: self.head.discard_control(),
        });
    }
}
