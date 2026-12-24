use crate::{frame, hpack, shared, talk};
use dope::queue;
use dope_manifold::{io, keep};
use sark::pack::rows;
use std::num;

/// a window opened by less than this costs the peer as much as us
const LEAST: u32 = 1 << 10;

/// one turn of a connection: the frames that its peer has sent
pub(crate) struct Wave<'t, 's, 'd, A: sark::App<'d>, T> {
    pub(crate) site: talk::Site<'t, 's, 'd, A, T>,
    pub(crate) waits: &'t mut crate::Waits<A::Held>,
    /// so many frames before others have their turn
    pub(crate) left: u32,
}

/// why it stops
pub(crate) enum Halt {
    /// a stream has something to do
    Row(u8),
    Full,
    /// no frame is whole any more, and is nothing of one left
    Dry(bool),
    Turn,
}

impl<'t, 's, 'd, A, T> Wave<'t, 's, 'd, A, T>
where
    A: sark::App<'d>,
    T: io::Pace,
    A::Host: keep::Lent<shared::Slot<'d, A>>,
{
    pub(crate) fn go(
        &mut self,
        decoder: &mut hpack::Decoder,
        slate: &mut rows::Slate,
    ) -> Result<Halt, crate::Fault> {
        while let Some(stream) = self.waits.late(self.site.seen.now, T::READ) {
            if self.fail(stream, crate::Code::Cancel)?.is_err() {
                return Ok(Halt::Full);
            }
        }
        if decoder.begun.is_some()
            && let Some(halt) = self.pieces(decoder, slate)?
        {
            return Ok(halt);
        }
        loop {
            use crate::frame::kind::{DATA, HEADERS};
            if self.site.space.spare() < crate::ROOM {
                return Ok(Halt::Full);
            }
            let Some(front) = crate::Front::read(self.site.input.bytes())? else {
                return Ok(Halt::Dry(self.site.input.is_empty()));
            };
            let halt = match front.kind() {
                HEADERS => {
                    let Some(block) = front.block(&mut self.site.input)? else {
                        return Ok(Halt::Dry(false));
                    };
                    let Some(stream) = front.stream else {
                        return Err(crate::Fault::BAD);
                    };
                    if front.is_whole() {
                        let went = self.head((decoder, slate), stream, front.is_last(), block);
                        self.went(stream, went)?
                    } else {
                        use crate::hpack::Begun;
                        let mut begun = Begun::new(stream, front.is_last());
                        begun.push((self.site.seen, &self.site.input), block);
                        decoder.begun = Some(Box::new(begun));
                        self.pieces(decoder, slate)?
                    }
                }
                DATA => {
                    let Some(data) = front.data(&mut self.site.input)? else {
                        return Ok(Halt::Dry(false));
                    };
                    let Some(stream) = front.stream else {
                        return Err(crate::Fault::BAD);
                    };
                    let went = self.data(stream, data);
                    self.went(stream, went)?
                }
                _ => self.other(front)?,
            };
            if let Some(halt) = halt {
                return Ok(halt);
            }
            if self.left == 0 {
                return Ok(Halt::Turn);
            }
            self.left -= 1;
        }
    }

    /// the next pieces of a head that has begun, and the head itself with the last of them
    #[inline(never)]
    fn pieces(
        &mut self,
        decoder: &mut hpack::Decoder,
        slate: &mut rows::Slate,
    ) -> Result<Option<Halt>, crate::Fault> {
        if self.site.space.spare() < crate::ROOM {
            return Ok(Some(Halt::Full));
        }
        while let Some(begun) = &mut decoder.begun {
            begun.fits(0)?;
            let Some(front) = crate::Front::more(self.site.input.bytes(), begun.stream)? else {
                break;
            };
            begun.fits(front.size())?;
            let Some(piece) = front.body(&mut self.site.input) else {
                break;
            };
            begun.push((self.site.seen, &self.site.input), piece);
            if front.is_whole()
                && let Some(begun) = decoder.begun.take()
            {
                decoder.pack();
                let (stream, is_last) = (begun.stream, begun.is_last);
                let went = self.head((decoder, slate), stream, is_last, begun.text());
                return self.went(stream, went);
            }
        }
        Ok(Some(Halt::Dry(false)))
    }

    /// a frame that brings nothing for a page
    #[inline(never)]
    fn other(&mut self, front: crate::Front) -> Result<Option<Halt>, crate::Fault> {
        let heard = match front.control(&mut self.site.input) {
            Ok(None) => return Ok(Some(Halt::Dry(false))),
            Ok(Some(control)) => self.read(control),
            Err(fault) => self.skip(fault).map(|()| None),
        };
        match heard {
            Ok(row) => Ok(row.map(Halt::Row)),
            Err(fault) => match fault.stream {
                Some(stream) => self.halt(stream, crate::Went::Cut(fault.code)),
                None => Err(fault),
            },
        }
    }

    #[inline(always)]
    fn went(
        &mut self,
        stream: num::NonZeroU32,
        went: crate::Went,
    ) -> Result<Option<Halt>, crate::Fault> {
        match went {
            crate::Went::Done => Ok(None),
            went => self.halt(stream, went),
        }
    }

    /// a frame did more to its stream than to be read
    #[inline(never)]
    fn halt(
        &mut self,
        stream: num::NonZeroU32,
        went: crate::Went,
    ) -> Result<Option<Halt>, crate::Fault> {
        let went = match went {
            crate::Went::Early(near) => self.site.shared.early(stream, near as usize),
            went => went,
        };
        Ok(match went {
            crate::Went::Done | crate::Went::Early(_) => None,
            crate::Went::Open(at) => Some(Halt::Row(at as u8)),
            crate::Went::Cut(code) => self.fail(stream, code)?.err().map(|_full| Halt::Full),
            crate::Went::End(code) => return Err(crate::Fault::end(code)),
        })
    }

    #[inline(always)]
    fn head(
        &mut self,
        (decoder, slate): (&mut hpack::Decoder, &mut rows::Slate),
        stream: num::NonZeroU32,
        is_last: bool,
        block: &[u8],
    ) -> crate::Went {
        if stream.get() & 1 == 0 {
            return crate::Went::End(crate::Code::Protocol);
        }
        use sark::pack::rows::Tally;
        let mut tally = Tally::default();
        if let Err(fault) = decoder.read(block, (&mut slate.rows, &mut tally), A::PATHS) {
            return crate::Fault::from(fault).into();
        }
        let section = &decoder.section(&slate.rows, &tally);
        let query = &mut slate.query;
        let went = match self.site.shared.roll.fresh(stream, self.waits.line.len()) {
            Some(fresh) => {
                use crate::talk::Ask;
                let went = Ask::hear(self, fresh, is_last, (section, query));
                // a block that nobody can read was never heard
                if let crate::Went::End(_) = went {
                    return went;
                }
                self.site.shared.roll.last = stream.get();
                went
            }
            None => {
                let late = self.late(stream, is_last, (section, query));
                late.unwrap_or_else(crate::Went::from)
            }
        };
        decoder.rest(self.site.seen);
        went
    }

    /// a head for a stream that is not new, or that finds no place
    #[inline(never)]
    fn late(
        &mut self,
        stream: num::NonZeroU32,
        is_last: bool,
        (section, query): (&rows::Section<'_>, &mut rows::Pad),
    ) -> Result<crate::Went, crate::Fault> {
        const END: frame::Data<'_> = frame::Data {
            body: &[],
            size: 0,
            is_last: true,
        };
        use crate::hpack::{Fault, MOST};
        section.check(query).map_err(Fault::from)?;
        if section.size() > MOST {
            return Err(crate::Fault::end(crate::Code::Calm));
        }
        let roll = &mut self.site.shared.roll;
        if stream.get() > roll.last {
            roll.last = stream.get();
            return Ok(crate::Went::Cut(crate::Code::Refused));
        }
        let is_sound = is_last && section.trailers().is_ok();
        if is_sound && let Some(went) = self.later().came(stream, END) {
            return Ok(went);
        }
        let roll = &mut self.site.shared.roll;
        if is_sound && roll.half.remove(stream).is_some() {
            return Ok(crate::Went::Done);
        }
        if self.waits.line.find(stream).is_some() || roll.half.find(stream).is_some() {
            return Ok(crate::Went::Cut(crate::Code::Protocol));
        }
        let Some(at) = roll.find(stream)? else {
            let is_cut = roll.is_cut(stream);
            return is_cut.then_some(crate::Went::Done).ok_or(crate::Fault::BAD);
        };
        let row = self.site.work.at(at.into()).ok_or(crate::Fault::LOST)?;
        if !is_sound && !row.own.own.come.is_last {
            return Ok(crate::Went::Cut(crate::Code::Protocol));
        }
        Ok(self.site.body(at, END))
    }

    #[inline(always)]
    fn data(&mut self, stream: num::NonZeroU32, data: frame::Data<'t>) -> crate::Went {
        let site = &mut self.site;
        let is_blank = data.body.is_empty() && !data.is_last;
        if is_blank
            && site
                .shared
                .quota
                .charge(sark::Cost::Blank, site.seen.now)
                .is_err()
        {
            return crate::Went::End(crate::Code::Calm);
        }
        let trunk = &mut site.shared.trunk;
        let Some(left) = trunk.less(data.size) else {
            return crate::Went::End(crate::Code::Flow);
        };
        if let Err(code) = trunk.came(left, &mut site.space) {
            return crate::Went::End(code);
        }
        match self.later().came(stream, data) {
            Some(went) => went,
            None => {
                let flow = self.flow(stream, data);
                flow.unwrap_or_else(crate::Went::from)
            }
        }
    }

    /// a part of a body whose page was called before
    #[inline(never)]
    fn flow(
        &mut self,
        stream: num::NonZeroU32,
        data: frame::Data<'t>,
    ) -> Result<crate::Went, crate::Fault> {
        let roll = &mut self.site.shared.roll;
        Ok(match roll.find(stream)? {
            Some(at) => self.site.body(at, data),
            None => roll.part(stream, data.is_last),
        })
    }

    #[cold]
    fn fail(
        &mut self,
        stream: num::NonZeroU32,
        code: crate::Code,
    ) -> Result<Result<(), queue::Full>, crate::Fault> {
        let site = &mut self.site;
        if let Some(wait) = self.waits.line.remove(stream) {
            site.work.rise(wait.seat);
        } else if let Ok(Some(at)) = site.shared.roll.find(stream) {
            site.shared.lose::<A, T>(at, site.work, site.host);
        }
        site.shared
            .cut(stream, code, &mut site.space, site.seen.now)
    }

    /// a fault on a stream that we have cut does no harm: its peer may not have heard of it
    #[cold]
    fn skip(&mut self, fault: crate::Fault) -> Result<(), crate::Fault> {
        let Some(id) = fault.stream else {
            return Err(fault);
        };
        let roll = &self.site.shared.roll;
        let is_ours = id.get() <= roll.last && id.get() & 1 != 0;
        let is_open = self.waits.line.find(id).is_some();
        if !is_open
            && (fault.code == crate::Code::Protocol || is_ours)
            && roll.find(id)?.is_none()
            && roll.is_cut(id)
        {
            return Ok(());
        }
        Err(fault)
    }

    fn settings(&mut self, rows: &[[u8; 6]]) -> Result<(), crate::Fault> {
        let site = &mut self.site;
        let shared = &mut *site.shared;
        for (old, new) in shared.hear(rows)? {
            for at in shared.roll.places() {
                let row = site.work.at(at.into()).ok_or(crate::Fault::LOST)?;
                let own = &mut row.own.own;
                own.cap.shift(old, new).map_err(crate::Fault::end)?;
                if own.is_shut && shared.most(&own.cap) != 0 {
                    row.live.bell(site.seen.wake()).wake();
                }
            }
            for (_, wait) in self.waits.line.iter_mut() {
                if let Some(parts) = wait.parts.as_deref_mut()
                    && let Some(cap) = &mut parts.cap
                {
                    cap.shift(old, new).map_err(crate::Fault::end)?;
                }
            }
            for (_, cap) in shared.roll.half.iter_mut() {
                cap.shift(old, new).map_err(crate::Fault::end)?;
            }
        }
        let sent = site.space.put(&crate::Frame::ack());
        sent.map_err(|_full| crate::Fault::LOST)
    }

    /// the row that has something to do now
    fn read(&mut self, control: frame::Control<'_>) -> Result<Option<u8>, crate::Fault> {
        let now = self.site.seen.now;
        match control {
            frame::Control::Settings(rows) => {
                self.site.shared.quota.charge(sark::Cost::Frame, now)?;
                self.settings(rows)?;
            }
            frame::Control::Ack if self.site.shared.settings.is_heard => {
                return Err(crate::Fault::BAD);
            }
            frame::Control::Ack => self.site.shared.settings.is_heard = true,
            frame::Control::Ping(data) => {
                let sent = self.site.space.put(&crate::Frame::pong(data));
                sent.map_err(|_full| crate::Fault::LOST)?;
            }
            frame::Control::Goaway(..) => {
                use crate::shared::Phase;
                self.site.shared.phase = Phase::Drain;
                self.site.shared.roll.shut();
            }
            frame::Control::Window { stream, more } => return self.window(stream, more),
            frame::Control::Reset(stream, _) => {
                let site = &mut self.site;
                if let Some(wait) = self.waits.line.remove(stream) {
                    site.work.rise(wait.seat);
                    site.shared.quota.charge(sark::Cost::Reset, now)?;
                } else if let Some(at) = site.shared.roll.find(stream)? {
                    site.shared.quota.charge(sark::Cost::Reset, now)?;
                    site.shared.lose::<A, T>(at, site.work, site.host);
                } else {
                    site.shared.roll.half.remove(stream);
                }
            }
            frame::Control::Other => {}
        }
        Ok(None)
    }

    /// we may send more, all of us or one stream
    fn window(
        &mut self,
        stream: Option<num::NonZeroU32>,
        more: num::NonZeroU32,
    ) -> Result<Option<u8>, crate::Fault> {
        let site = &mut self.site;
        let (shared, now) = (&mut *site.shared, site.seen.now);
        let Some(stream) = stream else {
            let is_few = shared.trunk.is_few();
            if is_few && more.get() < LEAST {
                shared.quota.charge(sark::Cost::Grant, now)?;
            }
            shared.trunk.cap.add(more).map_err(crate::Fault::end)?;
            if is_few {
                for at in shared.roll.places() {
                    let row = site.work.at(at.into()).ok_or(crate::Fault::LOST)?;
                    let own = &row.own.own;
                    if own.is_shut && own.cap.left() != 0 {
                        row.live.bell(site.seen.wake()).wake();
                    }
                }
            }
            return Ok(None);
        };
        let wrong = |code| crate::Fault::on(stream, code);
        if let Some((at, _)) = self.waits.line.find(stream) {
            let window = shared.settings.window;
            if let Some(wait) = self.waits.line.get_mut(at) {
                let cap = &mut wait.parts(&mut self.waits.spare).cap;
                use crate::Cap;
                let cap = cap.get_or_insert(Cap::new(window));
                cap.add(more).map_err(wrong)?;
            }
        } else if let Some(at) = shared.roll.find(stream)?
            && let Some(row) = site.work.at(at.into())
        {
            let own = &mut row.own.own;
            own.cap.add(more).map_err(wrong)?;
            if own.is_shut && shared.most(&own.cap) != 0 {
                if more.get() < LEAST {
                    shared.quota.charge(sark::Cost::Grant, now)?;
                }
                return Ok(Some(at));
            }
        } else if let Some((at, _)) = shared.roll.half.find(stream)
            && let Some(cap) = shared.roll.half.get_mut(at)
        {
            cap.add(more).map_err(wrong)?;
        }
        Ok(None)
    }

    /// all of a body, if it stands behind its head
    #[inline(always)]
    pub(crate) fn near(
        &mut self,
        asker: talk::Asker,
        size: crate::Size,
        expect: bool,
    ) -> Result<Option<&'t [u8]>, crate::Code> {
        if asker.is_last {
            return Ok(Some(&[]));
        }
        if expect {
            return Ok(None);
        }
        let trunk = &mut self.site.shared.trunk;
        if self.left != 0
            && let Ok(Some(front)) = crate::Front::read(self.site.input.bytes())
            && let Some(count) = front.ends(asker.stream)
            && size.is_whole(count)
            && let Some(left) = trunk.less(count as u32)
            && let Some(part) = front.body(&mut self.site.input)
        {
            self.left -= 1;
            trunk.came(left, &mut self.site.space)?;
            return Ok(Some(part));
        }
        Ok(None)
    }

    pub(crate) fn later(&mut self) -> talk::Later<'_, 't, 's, 'd, A, T> {
        talk::Later {
            site: &mut self.site,
            waits: &mut *self.waits,
        }
    }
}
