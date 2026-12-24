//! what stands around the pages of a server; generated code alone names it

use crate::{
    page::{self, outs},
    run,
};
use dope::timer;
use o3::data::bytes::write;
use sark::{head, reply, request};
use std::{cell, ops};

mod access;
mod call;
mod ids;
mod line;
mod lines;
mod miss;
mod origin;
mod pace;
mod record;

pub use access::Access;
pub(crate) use ids::Ids;
pub use origin::Origin;
pub(crate) use pace::Pace;
pub use record::Record;

/// what the layers keep beside the work of a page
pub trait Aside<T> {
    fn aside(&mut self) -> &mut T;
}

impl<W, T> Aside<T> for (W, T) {
    fn aside(&mut self) -> &mut T {
        &mut self.1
    }
}

/// the layers that a server states, or none
pub enum Layers<const ON: bool> {}

impl<S: run::Server> sark::Around<'_, S> for Layers<false> {}

impl<'d, S> sark::Around<'d, S> for Layers<true>
where
    S: run::Server,
    <S as sark::App<'d>>::Work: Aside<S::Access>,
{
    fn admit<P: sark::Page<'d, S>>(
        host: &mut crate::Host<'d, S>,
        request: &request::Request<'_>,
        has_body: bool,
        now: timer::Tick,
    ) -> Result<(), sark::Refusal> {
        if const { S::RATE.is_some() }
            && let Some(pace) = &mut host.pace
            && let Some(peer) = request.peer
        {
            pace.take(peer.ip().into(), now)?;
        }
        P::SHAPE.admit(request.head, has_body)
    }

    fn refuse<P: sark::Page<'d, S>, C: reply::Carrier>(
        host: &mut crate::Host<'d, S>,
        request: &request::Request<'_>,
        refusal: sark::Refusal,
        out: reply::Out<'_, C>,
    ) -> reply::Sent {
        let call = call::<S>(&mut host.ids, request);
        let id = call.as_ref().map(|call| call.id);
        let note = cell::Cell::new(None);
        let out = out.along(lines::Lines::<S>::on(C::WIRE, id), &note);
        let sent = P::refuse(host, request, refusal, out);
        if let Some(call) = call {
            call.sent::<S::Log>(note.get(), &sent, None);
        }
        sent
    }

    fn call<'w, 'a, 'o, P: sark::Page<'d, S>, C: reply::Carrier>(
        page: P,
        host: &mut crate::Host<'d, S>,
        seat: impl Into<Option<sark::Seat<'w, 'd, <S as sark::App<'d>>::Work>>>,
        request: &request::Request<'a>,
        asks: <P::Asks<'a> as head::Fields<'a>>::Slots,
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        let call = call::<S>(&mut host.ids, request);
        let id = call.as_ref().map(|call| call.id);
        let note = cell::Cell::new(None);
        if let Some(link) = request.link {
            link.also(lines::Lines::<S>::text(link.wire, id));
        }
        let mut seat: Option<sark::Seat<'w, 'd, _>> = seat.into();
        let seen = seat.as_ref().map(|seat| seat.seen);
        let again = seat.as_mut().map(sark::Seat::again);
        let out = out.along(lines::Lines::<S>::on(C::WIRE, id), &note);
        let step = page.call(host, again, request, asks, out);
        let record = call.and_then(|call| match &step {
            ops::ControlFlow::Continue(sent) => call.sent(note.get(), sent, seen),
            ops::ControlFlow::Break(_) => Some(Record::new(&call, None, seen)),
        });
        if record.is_some()
            && let Some(slot) = seat.and_then(|seat| seat.work.aside().slot())
        {
            *slot = record;
        }
        step
    }

    fn miss<V: sark::Visit<'d, S>>(visit: V, refusal: sark::Refusal) -> V::Out {
        use crate::around::miss::Miss;
        visit.page(Miss(refusal))
    }
}

fn call<'r, S: run::Server>(
    ids: &mut Ids,
    request: &'r request::Request<'r>,
) -> Option<call::Call<'r>> {
    <S::Access as Access<S::Log>>::ON.then(|| call::Call::new(ids.next(), request))
}

struct Watch<'a, S: run::Server> {
    /// the record of a page that waited, if there is one
    slot: Option<&'a mut Option<Record<S::Log>>>,
    note: cell::Cell<Option<reply::Note>>,
}

impl<'a, S: run::Server> Watch<'a, S> {
    const fn new(slot: Option<&'a mut Option<Record<S::Log>>>) -> Self {
        Self {
            slot,
            note: cell::Cell::new(None),
        }
    }

    fn id(&self) -> Option<ids::Id> {
        Some(self.slot.as_ref()?.as_ref()?.id())
    }

    fn lines(&self, wire: reply::Wire) -> impl write::Phrase + Copy + use<S> {
        lines::Lines::<S>::on(wire, self.id())
    }

    fn told(self, sent: &reply::Sent) {
        if let Some(slot) = self.slot
            && let Some(record) = slot.take()
        {
            *slot = record.sent(self.note.get(), sent);
        }
    }
}

pub(crate) struct Along<'a, S: run::Server, O> {
    outs: O,
    access: &'a mut S::Access,
}

impl<'a, S: run::Server, O> Along<'a, S, O> {
    pub(crate) const fn new(outs: O, access: &'a mut S::Access) -> Self {
        Self { outs, access }
    }
}

impl<S: run::Server, O: outs::Outs> page::Ends for Along<'_, S, O> {
    const WIRE: bool = O::WIRE;

    fn end<'l, R>(self, value: R::Output<'l>, turn: &mut dope_fiber::Turn<'_>) -> reply::Sent
    where
        R: page::Route + 'l,
    {
        let watch = Watch::<S>::new(self.access.slot());
        let out = self.outs.out(turn);
        let lines = watch.lines(out.wire());
        let out = out.along(lines, &watch.note);
        let sent = R::send(value, out);
        watch.told(&sent);
        sent
    }

    fn say<M>(self, value: impl sark::Response<M>, turn: &mut dope_fiber::Turn<'_>) -> reply::Sent {
        let watch = Watch::<S>::new(self.access.slot());
        let out = self.outs.out(turn);
        let lines = watch.lines(out.wire());
        let sent = value.send(out.along(lines, &watch.note));
        watch.told(&sent);
        sent
    }

    fn over(self, sent: reply::Sent) -> reply::Sent {
        Watch::<S>::new(self.access.slot()).told(&sent);
        sent
    }
}
