use crate::{
    files, head, press,
    reply::{self, Plan as _, apart},
};
use o3::data::bytes::write::{self, Phrase as _};

/// room for a line behind a body, and for a length that has more figures than were laid for it
const ENDS: usize = 32;

const NEAR: u64 = 4 << 10;

/// an answer of which only the body is missing
pub(crate) struct Page<'a, C: reply::Carrier, H, T> {
    pub(super) pen: reply::Pen<'a, C::Plan>,
    pub(super) room: C::Room,
    pub(super) headers: H,
    pub(super) trailers: T,
    pub(super) status: crate::Status,
}

impl<C: reply::Carrier, H: reply::Headers, T: reply::Headers> Page<'_, C, H, T> {
    #[inline(always)]
    pub(super) fn write<B: reply::Body<M>, M>(mut self, body: B) -> reply::Sent {
        use crate::reply::Few;
        let (offer, plan) = (self.pen.offer, &self.pen.carrier);
        let is_plain = offer.is_plain(B::MOST) && !plan.is_open() && plan.is_plain();
        let is_quiet = offer.is_silent && const { !C::WIRE.can_cut() };
        if !is_plain || !self.status.has_body() || is_quiet {
            return asked((self, body));
        }
        let lead = offer.lead(self.status, B::MEDIA, B::MOST);
        self.pen.carrier = self.pen.carrier.plain();
        if const { H::NONE && (T::NONE || T::LINE.is_some()) }
            && self.status == crate::Status::OK
            && let lead = sized::<C::Plan, T, B, M>(lead, &body)
            && let mut few = Few::BLANK
            && let Some(both) = self.pen.carrier.usual(lead, T::LINE, &mut few)
        {
            return self.usual(lead, both, body);
        }
        lay((self, lead, body))
    }

    #[inline(always)]
    pub(super) fn whole(self, whole: &'static reply::Whole) -> reply::Sent {
        let (offer, plan) = (self.pen.offer, &self.pen.carrier);
        if const { H::NONE && T::NONE }
            && self.status == crate::Status::OK
            && !offer.is_silent
            && let Some(text) = plan.whole(whole)
        {
            let is_plain = offer.is_plain(whole.text.len());
            if !(is_plain && !plan.is_open() && plan.is_plain()) {
                return asked((self, whole.text));
            }
            let mut sheet = C::open(self.room, text.most());
            sheet.run(text);
            return reply::Sent::done(sheet, (0, whole.text.len()), self.pen.seen);
        }
        self.write(whole.text)
    }

    /// the body of a request, which goes back from where it stands if it is long
    pub(crate) fn echo(self, bytes: &[u8]) -> reply::Sent {
        use crate::reply::BYTES;
        let (offer, size) = (self.pen.offer, bytes.len());
        let is_bare = self.pen.carrier.is_open() || offer.is_silent;
        let has_body = !is_bare && self.status.has_body();
        let is_whole = has_body && !offer.is_packed(&BYTES, size);
        if is_whole
            && size as u64 > NEAR
            && let Some(most) = self.pen.carrier.echo(bytes)
        {
            let lead = offer.lead(self.status, &BYTES, size);
            return self.ahead(lead, (reply::Place::Far, most), None);
        }
        self.write(bytes)
    }

    pub(super) fn blank(self) -> reply::Sent {
        use crate::reply::BLANK;
        let size = if self.status.is_bare() {
            reply::Size::None
        } else {
            reply::Size::Known(0)
        };
        self.bare(&BLANK, size)
    }

    pub(crate) fn bare(self, media: &'static reply::Media, size: reply::Size) -> reply::Sent {
        let lead = reply::Lead::new(self.status, media, size);
        self.told(lead)
    }

    /// a head that nothing follows
    pub(crate) fn told(self, lead: reply::Lead) -> reply::Sent {
        if self.pen.carrier.is_open() {
            return self.over();
        }
        let lead = lead.status(self.status);
        self.ahead(lead, (reply::Place::None, 0), None)
    }

    /// a head without the body of so many bytes that it tells of
    #[inline(never)]
    fn head(self, lead: reply::Lead, size: u64) -> reply::Sent {
        self.ahead(lead, (reply::Place::None, size), None)
    }

    pub(super) fn open(self, media: &'static reply::Media) -> reply::Opened {
        if !self.status.has_body() {
            return reply::Opened::Ends(self.blank());
        }
        let is_quiet = self.pen.offer.is_silent;
        let lead = reply::Lead::new(self.status, media, reply::Size::Open);
        let sent = self.ahead(lead, (reply::Place::Open, 0), None);
        if is_quiet || matches!(sent, reply::Sent::Busy) {
            reply::Opened::Ends(sent)
        } else {
            reply::Opened::Flows(sent)
        }
    }

    pub(super) fn load(mut self, media: &'static reply::Media, load: reply::Load) -> reply::Sent {
        if self.pen.carrier.is_open() || !self.status.has_body() {
            return self.blank();
        }
        let offer = self.pen.offer;
        let body = load.as_ref();
        let mut lead = offer.lead(self.status, media, body.len());
        if (offer.is_silent || !offer.is_plain(body.len()))
            && let coding = offer.pick(media, body.len(), &head::Coding::ALL)
            && coding != head::Coding::Plain
            && let Some(press) = self.pen.press.take()
        {
            return self.pack(press, lead, coding, body);
        }
        let size = body.len() as u64;
        if size > NEAR {
            lead.size = reply::Size::Known(size);
        }
        self.bring(lead, load)
    }

    pub(crate) fn file(self, lead: reply::Lead, load: reply::Load) -> reply::Sent {
        if self.pen.carrier.is_open() {
            return self.over();
        }
        let lead = lead.status(self.status);
        self.bring(lead, load)
    }

    pub(crate) fn goes(self, lead: reply::Lead, rest: files::Rest) -> reply::Sent {
        if self.pen.carrier.is_open() {
            return self.over();
        }
        let size = rest.size();
        let is_far = size != 0 && !self.pen.offer.is_silent;
        let place = if is_far {
            reply::Place::Far
        } else {
            reply::Place::None
        };
        let lead = lead.status(self.status);
        let sent = self.ahead(lead, (place, size), None);
        if is_far {
            use crate::reply::Then;
            sent.then(Then::File(rest))
        } else {
            sent
        }
    }

    fn bring(self, lead: reply::Lead, load: reply::Load) -> reply::Sent {
        let size = load.as_ref().len() as u64;
        if size == 0 || self.pen.offer.is_silent {
            return self.head(lead, size);
        }
        if size <= NEAR {
            return lay((self, lead, load.as_ref()));
        }
        self.ahead(lead, (reply::Place::Far, size), Some(load))
    }

    #[inline(never)]
    fn pack(
        self,
        press: &mut press::Press,
        lead: reply::Lead,
        coding: head::Coding,
        text: &[u8],
    ) -> reply::Sent {
        match press.pack(text, coding, self.pen.offer.accept) {
            Some((coding, pack)) => lay((self, lead.coded(coding), pack)),
            None => lay((self, lead, text)),
        }
    }

    /// its answer has begun already
    fn over(self) -> reply::Sent {
        if const { !T::NONE } {
            let mut sheet = reply::Sheet::default();
            self.pen.carrier.trail(&mut sheet, &self.trailers);
            let head = sheet.size();
            return reply::Sent::done(sheet, (head, 0), self.pen.seen);
        }
        if self.status.is_error() {
            reply::Sent::lost(None)
        } else {
            reply::Sent::Near(0)
        }
    }

    /// the head alone: `load` follows it by itself, its wire sends the body, or there is none
    #[inline(always)]
    fn ahead(
        self,
        lead: reply::Lead,
        (place, size): (reply::Place, u64),
        load: Option<reply::Load>,
    ) -> reply::Sent {
        let is_quiet = self.pen.offer.is_silent;
        let (plan, seen) = (self.pen.carrier, self.pen.seen);
        let gap = plan.gap(place, size);
        let blank = gap.size();
        let most = if const { H::NONE && T::NONE } {
            gap.most()
        } else {
            usize::MAX
        };
        let mut sheet = reply::front::begin::<C, H>(self.room, (&plan, lead), most);
        let start = sheet.size();
        let mut lines = reply::Lines::new(C::WIRE, &mut sheet);
        self.headers.write(&mut lines);
        let is_alone = place == reply::Place::None;
        if is_alone {
            self.trailers.write(&mut lines);
        }
        sheet.run(gap);
        let front = plan.frame(&mut sheet, (place, size), start);
        let seal = reply::Seal {
            front,
            gap: blank,
            at: sheet.size(),
            size: size as usize,
            place: match place {
                reply::Place::Open if is_quiet => reply::Place::None,
                place => place,
            },
            is_last: is_alone || const { T::NONE },
        };
        plan.seal(&mut sheet, lead, seal);
        let head = sheet.size();
        let sheet = sheet.fit(<C::Plan as reply::Plan>::LONG);
        let lines = if const { !T::NONE } && place == reply::Place::Far {
            use crate::reply::apart::tail;
            tail(&plan, &self.trailers)
        } else {
            None
        };
        if load.is_none() && lines.is_none() {
            return reply::Sent::done(sheet, (head, 0), seen);
        }
        reply::Sent::both(sheet, (load, lines), seen)
    }

    /// behind a front that was spelled when the program was compiled
    #[inline(always)]
    fn usual<B: reply::Body<M>, M>(
        self,
        lead: reply::Lead,
        (front, end): (impl write::Phrase, impl write::Phrase),
        body: B,
    ) -> reply::Sent {
        let plan = &self.pen.carrier;
        let start = front.size();
        let room = if const { T::NONE } { ends(lead) } else { ENDS };
        let ends = front.most() + end.most() + room;
        let most = body.most().saturating_add(ends);
        let mut sheet = C::open(self.room, most);
        if let Err(error) = body.write(&mut sheet, front) {
            return fail(error, self.pen);
        }
        let (at, size) = match lead.size {
            reply::Size::Known(size) => (sheet.size() - size as usize, size as usize),
            _ => (start, sheet.size() - start),
        };
        let is_apart = plan
            .most()
            .is_some_and(|most| sheet.is_own() || size > most || sheet.spare() < room);
        if is_apart {
            let gap = plan.gap(reply::Place::Near, lead.size.guess()).size();
            let seal = reply::Seal {
                front: at - gap,
                gap,
                at,
                size,
                place: reply::Place::Near,
                is_last: const { T::NONE },
            };
            let seen = self.pen.seen;
            return apart::apart((self.pen.carrier, lead, seal), sheet, &self.trailers, seen);
        }
        let at = plan.close(&mut sheet, lead, at);
        if self.pen.offer.is_silent {
            sheet.cut(at);
            return reply::Sent::done(sheet, (0, 0), self.pen.seen);
        }
        sheet.run(end);
        reply::Sent::done(sheet, (0, size), self.pen.seen)
    }
}

/// the request says more of its answer than usual: a coding, no body, or the last on its connection
#[inline(never)]
fn asked<C: reply::Carrier, H: reply::Headers, T: reply::Headers, B: reply::Body<M>, M>(
    (mut page, body): (Page<'_, C, H, T>, B),
) -> reply::Sent {
    if page.pen.carrier.is_open() || !page.status.has_body() {
        return page.blank();
    }
    let offer = page.pen.offer;
    let lead = offer.lead(page.status, B::MEDIA, B::MOST);
    let mut coding = offer.pick(B::MEDIA, B::MOST, &B::CODINGS);
    if coding == head::Coding::Plain {
        return lay((page, lead, body));
    }
    let Some(press) = page.pen.press.take() else {
        return lay((page, lead, body));
    };
    if const { matches!(B::CODINGS, [head::Coding::Brotli, ..]) } && coding == head::Coding::Brotli
    {
        use crate::press::brotli::Pack;
        match press.brotli().pack(&body) {
            Pack::Short(text) if !offer.accept.is_strict() => return lay((page, lead, text)),
            Pack::Whole(pack) => return lay((page, lead.coded(coding), pack)),
            Pack::Short(_) | Pack::Over => coding = head::Coding::Gzip,
        }
    }
    let mut text = press.text();
    let sent = match body.write(&mut text, "") {
        Err(error) => fail(error, page.pen),
        Ok(()) => {
            let text = &*text.text();
            if offer.is_packed(B::MEDIA, text.len()) {
                page.pack(press, lead, coding, text)
            } else {
                lay((page, lead, text))
            }
        }
    };
    press.text = text.into();
    sent
}

/// what is known of a body before it is written, unless its answer has said it itself; HTTP/2 says none before trailers
#[inline(always)]
fn sized<P: reply::Plan, T: reply::Headers, B: reply::Body<M>, M>(
    mut lead: reply::Lead,
    body: &B,
) -> reply::Lead {
    if const {
        use crate::reply::Wire;
        matches!(P::WIRE, Wire::Two) && !T::NONE
    } {
        lead.size = reply::Size::None;
    }
    if const { P::EXACT } && matches!(lead.size, reply::Size::Later(_)) {
        lead.size = match body.size() {
            Some(size) => reply::Size::Known(size as u64),
            None => reply::Size::Later(body.guess() as u64),
        };
    }
    lead
}

/// what a length may take more than was laid for it, if only the body tells it
#[inline(always)]
const fn ends(lead: reply::Lead) -> usize {
    match lead.size {
        reply::Size::Later(_) => ENDS,
        _ => 0,
    }
}

/// a head of any kind, and the body behind it
fn lay<C: reply::Carrier, H: reply::Headers, T: reply::Headers, B: reply::Body<M>, M>(
    (page, lead, body): (Page<'_, C, H, T>, reply::Lead, B),
) -> reply::Sent {
    let (plan, is_quiet) = (&page.pen.carrier, page.pen.offer.is_silent);
    let lead = sized::<C::Plan, T, B, M>(lead, &body);
    if const { T::NONE }
        && is_quiet
        && let reply::Size::Known(size) = lead.size
    {
        return page.head(lead, size);
    }
    let place = if is_quiet {
        reply::Place::None
    } else {
        reply::Place::Near
    };
    let guess = lead.size.near(&body);
    let gap = plan.gap(place, guess);
    let blank = gap.size();
    let mut seal = reply::Seal {
        front: 0,
        gap: blank,
        at: blank,
        size: 0,
        place,
        is_last: is_quiet || const { T::NONE },
    };
    let room = ends(lead);
    let most = if const { H::NONE && T::NONE } {
        body.most().saturating_add(gap.most() + room)
    } else {
        usize::MAX
    };
    let mut sheet;
    let laid = if const {
        H::NONE && !<C::Plan as reply::Plan>::FRAMES && !<C::Plan as reply::Plan>::LINES
    } {
        use crate::reply::front::front;
        let front = front::<C::Plan, H>(plan, lead);
        sheet = C::open(page.room, most.saturating_add(front.most()));
        seal.front = front.size();
        seal.at += seal.front;
        body.write(&mut sheet, (front, gap))
    } else {
        sheet = reply::front::begin::<C, H>(page.room, (plan, lead), most);
        seal.front = sheet.size();
        let mut lines = reply::Lines::new(C::WIRE, &mut sheet);
        page.headers.write(&mut lines);
        if const { <C::Plan as reply::Plan>::FRAMES } {
            sheet.run(gap);
            seal.front = plan.frame(&mut sheet, (place, guess), seal.front);
            seal.at = sheet.size();
            body.write(&mut sheet, "")
        } else {
            seal.at += sheet.size();
            body.write(&mut sheet, gap)
        }
    };
    if let Err(error) = laid {
        return fail(error, page.pen);
    }
    let end = sheet.size();
    seal.size = end - seal.at;
    if is_quiet && const { C::WIRE.can_cut() } {
        plan.seal(&mut sheet, lead, seal);
        let head = sheet.size() - seal.size;
        sheet.cut(head);
        return reply::Sent::done(sheet, (head, 0), page.pen.seen);
    }
    let long = <C::Plan as reply::Plan>::LONG;
    let is_apart = plan.most().is_some_and(|most| {
        let is_tight = sheet.is_own() || sheet.spare() < room;
        is_tight || seal.size > most || seal.at - blank > long
    });
    if is_quiet || is_apart {
        let seen = page.pen.seen;
        return apart::apart((page.pen.carrier, lead, seal), sheet, &page.trailers, seen);
    }
    plan.seal(&mut sheet, lead, seal);
    let head = seal.at + sheet.size() - end;
    if const { !T::NONE } {
        let size = sheet.size();
        plan.trail(&mut sheet, &page.trailers);
        let is_long = sheet.is_own() || sheet.size() - size > long;
        if is_long && plan.most().is_some() {
            sheet.cut(size);
            let seen = page.pen.seen;
            return apart::apart((page.pen.carrier, lead, seal), sheet, &page.trailers, seen);
        }
    }
    reply::Sent::done(sheet, (head, seal.size), page.pen.seen)
}

#[cold]
#[inline(never)]
fn fail<P: reply::Plan>(error: crate::Error, pen: reply::Pen<'_, P>) -> reply::Sent {
    use crate::reply::{Out, Response as _};
    error.send(Out::new(pen, reply::Sheet::default()))
}
