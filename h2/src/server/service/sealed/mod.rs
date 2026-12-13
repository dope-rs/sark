use crate::{
    conn::{self, event},
    frame::numbers::ErrorCode,
    server::{
        lane,
        response::status,
        service::{BytesBody, Connection, Incoming, Request, Route},
        task::{
            run,
            works::{self, events},
        },
    },
};
use dope::{
    core::driver::{route::Identity, schedule::app::Permit},
    manifold::network::listener::conn::Id,
};
use o3::buffer::resident::bound;
use sark_core::http::{
    field::metadata::section::{rules, state::decode},
    payload::response::dispatch,
};
use sark_core::{
    body::{self, credit},
    decode::Decode,
    life::mode::Disabled,
    manifold::{self, schedule::LANES, stream::Boundary},
};
use std::{convert::Infallible, ops::ControlFlow};

pub(super) mod route;

type Native<'d> = Connection<'d, rules::RetainRaw, event::Ignore>;

struct Direct<'a, 'b, 'm, 'w, 'd, R: run::Family<'d>, X: lane::Plan<'d>> {
    router: &'a mut works::Router<'b, R, (), ()>,
    state: &'a mut run::Requests<'d, R, LANES>,
    turn: &'a mut run::Turn<'m, 'w, 'd, X>,
}

impl<'d, ID, H, B, X> events::Dispatch<'d, X> for Direct<'_, '_, '_, '_, 'd, Route<H, B>, X>
where
    ID: Identity + 'd,
    H: manifold::Route<H, Request = Request, Kind = dispatch::Sync, Stream<'d> = dispatch::Never>,
    for<'value> H: manifold::Invoke<'d, H, &'value mut Option<BytesBody<'d>>, Infallible>,
    B: bound::Bound + 'd,
    X: lane::Plan<
            'd,
            Conn = Id<'d, ID>,
            Mode = Disabled,
            Fields = rules::RetainRaw,
            Evidence = event::Ignore,
        >,
{
    type Error = conn::Error;
    type Open = ();

    fn data<'work>(
        &mut self,
        key: crate::Key,
        delivery: events::Delivery<'_, '_, 'work, 'd, X>,
    ) -> ControlFlow<(), Permit<'work, 'd>> {
        let (native, data, boundary, permit) = delivery.take()?;
        self.router
            .receive(self.state, key, native, [data], boundary, self.turn);
        ControlFlow::Continue(permit)
    }

    fn head(
        self,
        native: &mut Native<'d>,
        key: crate::Key,
        head: decode::Head<rules::RetainRaw>,
        boundary: Boundary,
        permit: Permit<'_, 'd>,
    ) -> Result<(), Self::Error> {
        let Self {
            router,
            state,
            turn,
        } = self;
        let route = router.core.as_ref().get_ref();
        state.enter(|book| {
            let (head, length) = match route.try_head(head) {
                Ok(head) => head,
                Err(error) => {
                    if let Err(code) = status::queue::<_, (), _, LANES, false>(
                        book.requests,
                        native.egress(),
                        key,
                        turn.limits.max_outbound_bytes,
                        error.status(),
                        turn.mode,
                    ) {
                        close(book, native, key, Some(code));
                    }
                    return Ok(());
                }
            };
            let direct = (matches!(boundary, Boundary::End) && !book.requests.has_runnable())
                .then_some(permit);
            let mut opening = run::Opening::new(book, native, turn, key, boundary);
            let start = match opening.body::<body::Segmented, false>(length, usize::MAX) {
                Ok(start) => start,
                Err(code) => {
                    drop(head);
                    native.egress().cancel(key, code);
                    return Ok(());
                }
            };
            let result = <Route<H, B> as run::Select<'d, ID, LANES, false>>::start::<
                H,
                H,
                _,
                _,
                (),
                { u8::MAX },
            >(
                &mut opening,
                head.into(),
                start,
                (Incoming::Open, Incoming::Ready),
                direct,
                &route.handler,
                (),
            )?;
            if let ControlFlow::Break(code) = result {
                native.egress().cancel(key, code);
            }
            Ok(())
        })
    }

    fn trailers(
        &mut self,
        native: &mut Native<'d>,
        key: crate::Key,
        head: decode::Head<rules::RetainRaw, ()>,
        boundary: Boundary,
    ) {
        if matches!(boundary, Boundary::End) {
            self.router
                .receive(self.state, key, native, [], boundary, self.turn);
        }
        drop(head);
    }

    fn reset(
        &mut self,
        native: &mut Native<'d>,
        key: crate::Key,
        _: ErrorCode,
        _: Option<Infallible>,
    ) {
        self.state.enter(|book| close(book, native, key, None));
    }

    fn retired(&mut self, write: Infallible) {
        match write {}
    }

    fn session(&mut self) -> Option<(Id<'d, ID>, &mut Disabled)> {
        None
    }
}

fn close<'d, O: credit::Origin>(
    book: &mut run::Book<'_, Incoming<'d, O>, O, LANES>,
    native: &mut Native<'d>,
    key: crate::Key,
    pending: Option<ErrorCode>,
) {
    if let Some(entry) = book.requests.occupied(key) {
        Incoming::close(entry, &mut book.body_credit, native, pending);
    } else if let Some(code) = pending {
        native.egress().cancel(key, code);
    }
}
