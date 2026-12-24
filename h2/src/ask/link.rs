use crate::{
    ask::{self, body},
    frame, hpack, window,
};
use dope_manifold::io;
use sark::{pack::rows, reply};
use std::num;

/// what was said to one request
pub(crate) enum Heard<'w> {
    /// `true`: its answer has ended with it
    Head((sark::Status, Vec<u8>), bool),
    Part(&'w [u8], bool),
    Over,
    /// over before its time; the code that its peer hears, if it has not said so itself
    Cut(crate::Cut, Option<crate::Code>),
}

/// to the request in which place; none: a frame that was for no request
type Said<'w> = Option<(usize, Heard<'w>)>;

/// the streams of a connection, and what they share
pub(crate) struct Link<T> {
    pub(super) settings: crate::Settings,
    pub(super) trunk: window::Trunk,
    pub(super) encoder: crate::Encoder,
    decoder: hpack::Decoder,
    pub(super) line: crate::Line<ask::Asked<T>>,
    pub(super) roll: ask::Roll,
    quota: sark::Quota,
}

impl<T> Default for Link<T> {
    fn default() -> Self {
        Self {
            settings: crate::Settings::INITIAL,
            trunk: window::Trunk::default(),
            encoder: crate::Encoder::default(),
            decoder: hpack::Decoder::default(),
            line: crate::Line::default(),
            roll: ask::Roll::NEW,
            quota: sark::Quota::NEW,
        }
    }
}

impl<T> Link<T> {
    /// reads one frame; none if no whole one is left
    pub(super) fn read<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        wire: &mut io::Io<'w, '_, O>,
        rows: &mut rows::Rows,
    ) -> Result<Option<Said<'w>>, crate::Fault> {
        use crate::frame::kind::{DATA, HEADERS, SETTINGS};
        if self.decoder.begun.is_some() {
            return self.pieces(wire, rows);
        }
        let Some(front) = crate::Front::read(wire.input.bytes())? else {
            return Ok(None);
        };
        if front.kind() != SETTINGS && !self.roll.is_met() {
            return Err(crate::Fault::BAD);
        }
        match front.kind() {
            HEADERS => {
                use crate::hpack::Begun;
                let Some(block) = front.block(&mut wire.input)? else {
                    return Ok(None);
                };
                let stream = front.stream.ok_or(crate::Fault::BAD)?;
                if front.is_whole() {
                    let head = (stream, front.is_last());
                    return self.head(head, block, rows, &wire.seen).map(Some);
                }
                let mut begun = Begun::new(stream, front.is_last());
                begun.push((&wire.seen, &wire.input), block);
                self.decoder.begun = Some(Box::new(begun));
                self.pieces(wire, rows)
            }
            DATA => {
                let Some(data) = front.data(&mut wire.input)? else {
                    return Ok(None);
                };
                let stream = front.stream.ok_or(crate::Fault::BAD)?;
                self.data(stream, data, wire).map(Some)
            }
            _ => match front.control(&mut wire.input) {
                Ok(None) => Ok(None),
                Ok(Some(control)) => self.control(control, wire).map(Some),
                Err(crate::Fault {
                    code,
                    stream: Some(stream),
                }) => Ok(Some(
                    self.find(stream)?
                        .map(|at| (at, Heard::Cut(body::BAD, Some(code)))),
                )),
                Err(fault) => Err(fault),
            },
        }
    }

    /// the place of a stream; none if its answer is over, or nobody waits for it
    fn find(&self, stream: num::NonZeroU32) -> Result<Option<usize>, crate::Fault> {
        if !self.roll.is_known(stream) {
            return Err(crate::Fault::BAD);
        }
        Ok(self.line.find(stream).map(|(at, _asked)| at))
    }

    /// the pieces of a head that has begun
    fn pieces<'w, O>(
        &mut self,
        wire: &mut io::Io<'w, '_, O>,
        rows: &mut rows::Rows,
    ) -> Result<Option<Said<'w>>, crate::Fault> {
        while let Some(begun) = &mut self.decoder.begun {
            begun.fits(0)?;
            let Some(front) = crate::Front::more(wire.input.bytes(), begun.stream)? else {
                break;
            };
            begun.fits(front.size())?;
            let Some(piece) = front.body(&mut wire.input) else {
                break;
            };
            begun.push((&wire.seen, &wire.input), piece);
            if front.is_whole()
                && let Some(begun) = self.decoder.begun.take()
            {
                self.decoder.pack();
                let head = (begun.stream, begun.is_last);
                return self.head(head, begun.text(), rows, &wire.seen).map(Some);
            }
        }
        Ok(None)
    }

    /// a head, or the lines behind a body: read also when nobody waits, for its rows go into the table
    fn head<'w>(
        &mut self,
        (stream, is_last): (num::NonZeroU32, bool),
        block: &[u8],
        rows: &mut rows::Rows,
        seen: &io::Seen<'_, '_>,
    ) -> Result<Said<'w>, crate::Fault> {
        use sark::{head::Paths, pack::rows::Tally};
        static PATHS: Paths = Paths::NONE;
        let at = self.find(stream)?;
        let mut tally = Tally::default();
        self.decoder.read(block, (&mut *rows, &mut tally), &PATHS)?;
        let mut said = None;
        if let Some(at) = at
            && let Some(row) = self.line.get_mut(at)
        {
            let section = self.decoder.section(rows, &tally);
            let heard = match row.head(&section, is_last) {
                Ok(Some(head)) => Some(Heard::Head(head, is_last)),
                Ok(None) => is_last.then_some(Heard::Over),
                Err(why) => Some(Heard::Cut(why, Some(why.code()))),
            };
            said = heard.map(|heard| (at, heard));
        }
        self.decoder.rest(seen);
        Ok(said)
    }

    fn data<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        stream: num::NonZeroU32,
        data: frame::Data<'w>,
        wire: &mut io::Io<'w, '_, O>,
    ) -> Result<Said<'w>, crate::Fault> {
        if data.body.is_empty() && !data.is_last {
            self.quota.charge(sark::Cost::Blank, wire.seen.now)?;
        }
        let mut space = wire.out.space();
        let left = self.trunk.less(data.size);
        let left = left.ok_or(crate::Fault::end(crate::Code::Flow))?;
        let came = self.trunk.came(left, &mut space);
        came.map_err(crate::Fault::end)?;
        let Some(at) = self.find(stream)? else {
            return Ok(None);
        };
        let row = self.line.get_mut(at).ok_or(crate::Fault::LOST)?;
        if let Err(why) = row.part(data) {
            return Ok(Some((at, Heard::Cut(why, Some(why.code())))));
        }
        if data.is_last && data.body.is_empty() {
            return Ok(Some((at, Heard::Over)));
        }
        if !data.is_last
            && let Some(more) = row.body.lacks()
        {
            let sent = space.put(&crate::Frame::window(Some(stream), more));
            sent.map_err(|_full| crate::Fault::LOST)?;
        }
        Ok(Some((at, Heard::Part(data.body, data.is_last))))
    }

    /// as much of the bodies that wait as the page and the windows take, the oldest first
    pub(super) fn goes<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        wire: &mut io::Io<'w, '_, O>,
    ) -> Result<(), io::Step> {
        let frame = self.settings.frame as usize;
        for (stream, row) in self.line.iter_mut() {
            while let Some(load) = &mut row.load {
                let most = self.trunk.cap.left().min(row.cap.left()).min(frame);
                if most == 0 {
                    break;
                }
                let (sent, is_done) = load.data((&mut wire.out, &wire.seen), stream, most)?;
                self.trunk.cap.spend(sent);
                row.cap.spend(sent);
                if is_done {
                    row.load = None;
                }
            }
        }
        Ok(())
    }

    fn control<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        control: frame::Control<'_>,
        wire: &mut io::Io<'w, '_, O>,
    ) -> Result<Said<'w>, crate::Fault> {
        let mut space = wire.out.space();
        let mut owes = |text: &[u8]| space.put(text).map_err(|_full| crate::Fault::LOST);
        match control {
            frame::Control::Settings(rows) => {
                use crate::settings::most;
                self.quota.charge(sark::Cost::Frame, wire.seen.now)?;
                let (low, windows) = self.settings.read(rows)?;
                self.encoder.limit(low, self.settings.table);
                for (old, new) in windows {
                    for (_, row) in self.line.iter_mut() {
                        row.cap.shift(old, new).map_err(crate::Fault::end)?;
                    }
                }
                self.roll.hear(most(rows));
                owes(&crate::Frame::ack())?;
            }
            frame::Control::Ack if self.settings.is_heard || !self.roll.is_met() => {
                return Err(crate::Fault::BAD);
            }
            frame::Control::Ack => self.settings.is_heard = true,
            frame::Control::Ping(data) => owes(&crate::Frame::pong(data))?,
            frame::Control::Goaway(last, code) => self.roll.shut(last, code.into()),
            frame::Control::Window { stream: None, more } => {
                self.trunk.cap.add(more).map_err(crate::Fault::end)?;
            }
            frame::Control::Window {
                stream: Some(stream),
                more,
            } => {
                if let Some(at) = self.find(stream)?
                    && let Some(row) = self.line.get_mut(at)
                    && let Err(code) = row.cap.add(more)
                {
                    return Ok(Some((at, Heard::Cut(body::BAD, Some(code)))));
                }
            }
            frame::Control::Reset(stream, code) => {
                if let Some(at) = self.find(stream)? {
                    let why = match code.into() {
                        code @ crate::Code::Refused => crate::Cut::Never(code),
                        code => crate::Cut::Reset(code),
                    };
                    return Ok(Some((at, Heard::Cut(why, None))));
                }
            }
            frame::Control::Other => {}
        }
        Ok(None)
    }
}
