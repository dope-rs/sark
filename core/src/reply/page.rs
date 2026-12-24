use crate::{
    files, head, press,
    reply::{self, Plan as _},
};
use o3::data::bytes::write::{self, Phrase as _};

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
            && let lead = sized::<C::Plan, B, M>(lead, &body)
            && let Some(both) = self.pen.carrier.usual(lead, T::LINE)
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
            return done(sheet, 0, whole.text.len());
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
            return self.ahead(lead, reply::Place::Far, most);
        }
        self.write(bytes)
    }

    pub(super) fn blank(self) -> reply::Sent {
        let size = if self.status.is_bare() {
            reply::Size::None
        } else {
            reply::Size::Known(0)
        };
        self.bare(&reply::BLANK, size)
    }

    pub(crate) fn bare(self, media: &'static reply::Media, size: reply::Size) -> reply::Sent {
        if self.pen.carrier.is_open() {
            return self.over();
        }
        let lead = reply::Lead::new(self.status, media, size);
        self.ahead(lead, reply::Place::None, 0)
    }

    pub(super) fn open(self, media: &'static reply::Media) -> reply::Opened {
        if !self.status.has_body() {
            return reply::Opened::Ends(self.blank());
        }
        let is_quiet = self.pen.offer.is_silent;
        let lead = reply::Lead::new(self.status, media, reply::Size::Open);
        let sent = self.ahead(lead, reply::Place::Open, 0);
        if is_quiet {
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

    pub(crate) fn file(self, load: reply::Load) -> reply::Sent {
        if self.pen.carrier.is_open() {
            return self.over();
        }
        let lead = reply::Lead::new(self.status, &reply::BLANK, reply::Size::None);
        self.bring(lead, load)
    }

    pub(crate) fn goes(self, rest: files::Rest) -> reply::Sent {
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
        let lead = reply::Lead::new(self.status, &reply::BLANK, reply::Size::None);
        let sent = self.ahead(lead, place, size);
        if is_far {
            sent.then(Some(reply::Then::File(rest)))
        } else {
            sent
        }
    }

    fn bring(self, lead: reply::Lead, load: reply::Load) -> reply::Sent {
        let size = load.as_ref().len() as u64;
        if size == 0 || self.pen.offer.is_silent {
            return self.ahead(lead, reply::Place::None, size);
        }
        if size <= NEAR {
            return lay((self, lead, load.as_ref()));
        }
        self.ahead(lead, reply::Place::Far, size).and(load)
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
            return done(sheet, head, 0);
        }
        if self.status.is_error() {
            reply::Sent::lost(None)
        } else {
            reply::Sent::Near(0)
        }
    }

    /// the head alone, its body goes out by itself or there is none
    #[inline(always)]
    fn ahead(self, lead: reply::Lead, place: reply::Place, size: u64) -> reply::Sent {
        let is_quiet = self.pen.offer.is_silent;
        let plan = self.pen.carrier;
        let front = plan.front(lead);
        let gap = plan.gap(place);
        let start = front.size();
        let most = if const { H::NONE && T::NONE } {
            front.most() + gap.most()
        } else {
            usize::MAX
        };
        let mut sheet = C::open(self.room, most);
        sheet.run(front);
        let mut lines = reply::Lines::new(C::WIRE, &mut sheet);
        self.headers.write(&mut lines);
        let is_alone = place == reply::Place::None;
        if is_alone {
            self.trailers.write(&mut lines);
        }
        sheet.run(gap);
        let seal = reply::Seal {
            front: start,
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
        let sent = done(fit::<C::Plan>(sheet, head), head, 0);
        if const { !T::NONE } && place == reply::Place::Far {
            return sent.then(tail(&plan, &self.trailers));
        }
        sent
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
        let most = body.most().saturating_add(front.most() + end.most());
        let mut sheet = C::open(self.room, most);
        if let Err(error) = body.write(&mut sheet, front) {
            return fail(error, self.pen);
        }
        let (at, size) = match lead.size {
            reply::Size::Known(size) => (sheet.size() - size as usize, size as usize),
            _ => (start, sheet.size() - start),
        };
        let is_apart = plan.most().is_some_and(|most| {
            sheet.is_own() || size > most || const { !T::NONE } && sheet.spare() < ENDS
        });
        if is_apart {
            let seal = reply::Seal {
                front: at - plan.gap(reply::Place::Near).size(),
                at,
                size,
                place: reply::Place::Near,
                is_last: const { T::NONE },
            };
            return apart((self.pen.carrier, lead, seal), sheet, &self.trailers);
        }
        let at = plan.close(&mut sheet, lead, at);
        if self.pen.offer.is_silent {
            sheet.cut(at);
            return done(sheet, 0, 0);
        }
        sheet.run(end);
        done(sheet, 0, size)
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

/// what is known of a body before it is written, for a wire that says it and an answer that has not said it itself
#[inline(always)]
fn sized<P: reply::Plan, B: reply::Body<M>, M>(mut lead: reply::Lead, body: &B) -> reply::Lead {
    if const { P::EXACT } && matches!(lead.size, reply::Size::Later(_)) {
        use crate::reply::Places;
        lead.size = match body.size() {
            Some(size) => reply::Size::Known(size as u64),
            None => reply::Size::Later(Places::of(body.guess())),
        };
    }
    lead
}

/// a head of any kind, and the body behind it
fn lay<C: reply::Carrier, H: reply::Headers, T: reply::Headers, B: reply::Body<M>, M>(
    (page, lead, body): (Page<'_, C, H, T>, reply::Lead, B),
) -> reply::Sent {
    let (plan, is_quiet) = (&page.pen.carrier, page.pen.offer.is_silent);
    let lead = sized::<C::Plan, B, M>(lead, &body);
    let place = if is_quiet {
        reply::Place::None
    } else {
        reply::Place::Near
    };
    let front = plan.front(lead);
    let gap = plan.gap(place);
    let blank = gap.size();
    let mut seal = reply::Seal {
        front: front.size(),
        at: blank,
        size: 0,
        place,
        is_last: is_quiet || const { T::NONE },
    };
    let most = if const { H::NONE && T::NONE } {
        body.most().saturating_add(front.most() + gap.most())
    } else {
        usize::MAX
    };
    let mut sheet = C::open(page.room, most);
    let laid = if const { H::NONE } {
        seal.at += seal.front;
        body.write(&mut sheet, (front, gap))
    } else {
        sheet.run(front);
        let mut lines = reply::Lines::new(C::WIRE, &mut sheet);
        page.headers.write(&mut lines);
        seal.at += sheet.size();
        body.write(&mut sheet, gap)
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
        return done(sheet, head, 0);
    }
    let long = <C::Plan as reply::Plan>::LONG;
    let is_apart = plan
        .most()
        .is_some_and(|most| sheet.is_own() || seal.size > most || seal.at - blank > long);
    if is_quiet || is_apart {
        return apart((page.pen.carrier, lead, seal), sheet, &page.trailers);
    }
    plan.seal(&mut sheet, lead, seal);
    let head = seal.at + sheet.size() - end;
    if const { !T::NONE } {
        let size = sheet.size();
        plan.trail(&mut sheet, &page.trailers);
        let is_long = sheet.is_own() || sheet.size() - size > long;
        if is_long && plan.most().is_some() {
            sheet.cut(size);
            return apart((page.pen.carrier, lead, seal), sheet, &page.trailers);
        }
    }
    done(sheet, head, seal.size)
}

#[cold]
#[inline(never)]
fn fail<P: reply::Plan>(error: crate::Error, pen: reply::Pen<'_, P>) -> reply::Sent {
    use crate::reply::{Out, Response as _};
    error.send(Out::new(pen, reply::Sheet::default()))
}

#[inline(always)]
fn fit<P: reply::Plan>(sheet: reply::Sheet<'_>, head: usize) -> reply::Sheet<'_> {
    if head > P::LONG {
        Vec::from(sheet).into()
    } else {
        sheet
    }
}

/// a body that does not fit behind its head goes out by itself, and what stands behind it after that
#[inline(never)]
fn apart<P: reply::Plan, T: reply::Headers>(
    (plan, lead, seal): (P, reply::Lead, reply::Seal),
    mut sheet: reply::Sheet<'_>,
    trailers: &T,
) -> reply::Sent {
    let at = seal.at - plan.gap(seal.place).size();
    let has_body = seal.place != reply::Place::None;
    let is_own = sheet.is_own() || at > P::LONG;
    let mut body = Vec::new();
    if has_body && is_own {
        body = sheet.into();
        sheet = body[..at].to_vec().into();
    } else if has_body {
        body = sheet.text()[seal.at..].to_vec();
    }
    sheet.cut(at);
    sheet = fit::<P>(sheet, at);
    let place = if has_body {
        reply::Place::Far
    } else {
        reply::Place::None
    };
    let gap = plan.gap(place);
    let far = reply::Seal {
        at: at + gap.size(),
        place,
        ..seal
    };
    sheet.run(gap);
    plan.seal(&mut sheet, lead, far);
    let head = sheet.size();
    if !has_body {
        return done(sheet, head, 0);
    }
    let sent = if is_own {
        body.splice(..seal.at, Vec::from(sheet));
        kept(body.into(), head)
    } else {
        done(sheet, head, 0).and(body.into())
    };
    if const { T::NONE } {
        sent
    } else {
        sent.then(tail(&plan, trailers))
    }
}

#[cold]
#[inline(never)]
fn tail(plan: &impl reply::Plan, trailers: &impl reply::Headers) -> Option<reply::Then> {
    let mut sheet = reply::Sheet::default();
    plan.after(&mut sheet, trailers);
    (sheet.size() != 0).then(|| reply::Then::Lines(sheet.into()))
}

#[inline(always)]
fn done(sheet: reply::Sheet<'_>, head: usize, size: usize) -> reply::Sent {
    match sheet.finish() {
        None => reply::Sent::Near(size),
        Some(text) => kept(text, head),
    }
}

#[cold]
fn kept(text: reply::Load, head: usize) -> reply::Sent {
    use crate::reply::More;
    let text = match text {
        reply::Load::Own(text) if head == 0 => return reply::Sent::Text(text),
        text => text,
    };
    let more = More {
        text: Some(text),
        head,
        ..More::default()
    };
    reply::Sent::More(more.into())
}
