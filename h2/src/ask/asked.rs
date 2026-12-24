use crate::{
    ask::{self, body},
    frame, talk,
};
use dope::timer;
use sark::{pack::rows, reply};

/// so much of a body has its place at once behind the lines of its head
const NEAR: u64 = 64 << 10;

/// a request on its stream, until its answer has ended
pub(crate) struct Asked<T> {
    pub(super) own: T,
    /// when it went out
    pub(super) since: timer::Tick,
    pub(super) cap: crate::Cap,
    /// what of its body has still to go
    pub(super) load: Option<talk::Send>,
    pub(super) body: ask::Body,
    /// its answer has no body, whatever the lines say
    is_bare: bool,
    /// the last head of its answer is here
    is_begun: bool,
}

impl<T> Asked<T> {
    pub(super) fn new(
        own: T,
        load: Option<reply::Owed>,
        (limit, is_bare): (u32, bool),
        (cap, since): (i32, timer::Tick),
    ) -> Self {
        Self {
            own,
            since,
            cap: crate::Cap::new(cap),
            load: load.map(|load| talk::Send::new(load, 0, None)),
            body: ask::Body::new(limit),
            is_bare,
            is_begun: false,
        }
    }

    /// a head of its answer, or the lines behind its body; none: nothing is said by them alone
    pub(super) fn head(
        &mut self,
        section: &rows::Section<'_>,
        is_last: bool,
    ) -> Result<Option<(sark::Status, Vec<u8>)>, crate::Cut> {
        use sark::{Refusal, pack::rows::Fault};
        if self.is_begun {
            self.body.over()?;
            let is_over = is_last && section.trailers().is_ok();
            return if is_over { Ok(None) } else { Err(body::BAD) };
        }
        let answer = section.answer().map_err(|fault| match fault {
            Fault::Long => crate::Cut::Wrong(Refusal::Head),
            _ => body::BAD,
        })?;
        let code = answer.status();
        if let 100..200 = code {
            let is_one = code != 101 && !is_last;
            return if is_one { Ok(None) } else { Err(body::BAD) };
        }
        let status = sark::Status::from_u16(code).map_err(|_range| body::BAD)?;
        let told = if self.is_bare || status.is_bare() {
            Some(0)
        } else {
            answer.length()
        };
        self.body.told(told)?;
        self.is_begun = true;
        if is_last {
            self.body.over()?;
        }
        let near = told.unwrap_or_default().min(NEAR) as usize;
        let mut lines = Vec::with_capacity(section.size() + near);
        for (name, value) in answer.lines() {
            for part in [name, b": ", value, b"\r\n"] {
                lines.extend_from_slice(part);
            }
        }
        Ok(Some((status, lines)))
    }

    pub(super) fn part(&mut self, data: frame::Data<'_>) -> Result<(), crate::Cut> {
        if self.is_begun {
            self.body.take(data)
        } else {
            Err(body::BAD)
        }
    }
}
