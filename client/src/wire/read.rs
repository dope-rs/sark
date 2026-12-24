use dope::timer;
use dope_manifold::{desk, io};
use sark::{head, request};

pub(super) const WINDOW: usize = 16 << 10;

pub(super) struct Read {
    state: State,
    limit: u32,
    /// it was we who asked for gzip, so we undo it
    ours: bool,
    kept: Vec<u8>,
}

enum State {
    Head(sark::Verb),
    Body {
        info: crate::Info,
        body: sark_h1::Body,
        idle: Option<timer::Span>,
    },
}

pub(super) enum Then {
    More,
    Whole {
        info: crate::Info,
        kept: Option<Vec<u8>>,
        idle: Option<timer::Span>,
    },
}

#[derive(Default)]
struct Told {
    idle: Option<timer::Span>,
    /// whether gzip is its one coding
    gzip: Option<bool>,
}

impl<'a> head::Fields<'a> for Told {
    const NAMES: head::List = head::List::of(&["keep-alive", "content-encoding"]);

    type Slots = Self;
    type Held = head::Own<Self>;

    fn file(told: &mut Self, at: usize, text: request::Text<'a>) {
        if at == 0 {
            told.idle = timeout(text.raw()).or(told.idle);
        } else {
            told.gzip = Some(told.gzip.is_none() && text.is_named("gzip"));
        }
    }
}

fn timeout(value: &[u8]) -> Option<timer::Span> {
    for part in value.split(|&b| b == b',') {
        let mut pieces = part.splitn(2, |&b| b == b'=');
        let (Some(name), Some(value)) = (pieces.next(), pieces.next()) else {
            continue;
        };
        if name.trim_ascii().eq_ignore_ascii_case(b"timeout") {
            use o3::proof::decimal::{Entire, Liberal, Parsing, Signless};
            let seconds =
                Parsing::<u32, Signless, Liberal, Entire>::parse(value.trim_ascii()).ok()?;
            let seconds = u64::from(seconds.saturating_sub(1));
            return Some(timer::Span::ms(1000 * seconds));
        }
    }
    None
}

/// a line that is true of the packed body alone
fn is_packed(line: &[u8]) -> bool {
    use sark::head::Lines;
    Lines::new(line)
        .any(|(name, _value)| name.is_named("content-encoding") || name.is_named("content-length"))
}

impl Read {
    pub(super) const fn new(verb: sark::Verb, limit: u32, ours: bool) -> Self {
        Self {
            state: State::Head(verb),
            limit,
            ours,
            kept: Vec::new(),
        }
    }

    fn head(&mut self, input: &mut io::Input<'_>, idle: timer::Span) -> Result<(), crate::Fault> {
        while let State::Head(verb) = self.state {
            use sark::head::LIMIT;
            use sark_h1::ask::{Answer, Code};
            let bytes = input.bytes();
            let Some((answer, told)) = Answer::read::<Told>(bytes, verb)? else {
                if bytes.len() >= LIMIT {
                    return Err(sark::Refusal::Head.into());
                }
                break;
            };
            if answer.size > LIMIT {
                return Err(sark::Refusal::Head.into());
            }
            let status = match answer.code {
                Code::Switch => return Err(crate::Fault::Switch),
                Code::Info(_) => {
                    input.take(answer.size).ok_or(sark::Refusal::Bad)?;
                    continue;
                }
                Code::Status(status) => status,
            };
            if matches!(answer.body, sark_h1::Body::Length(n) if n.get() > u64::from(self.limit)) {
                return Err(crate::Fault::Limit(self.limit));
            }
            let has_body = answer.body.has_body();
            if has_body && answer.is_coded {
                return Err(crate::Fault::Coding);
            }
            let fields = answer.lines.len();
            self.state = State::Body {
                info: crate::Info {
                    status,
                    fields: fields as u16,
                    gzip: self.ours && has_body && told.gzip == Some(true),
                },
                body: answer.body,
                idle: (!answer.is_last).then(|| told.idle.unwrap_or(idle)),
            };
            input
                .take(answer.size - fields - 2)
                .ok_or(sark::Refusal::Bad)?;
        }
        Ok(())
    }

    pub(super) fn feed<Q: crate::Request>(
        &mut self,
        mut order: desk::Order<'_, '_, crate::Pool<Q>>,
        mut input: io::Input<'_>,
        ended: bool,
        idle: timer::Span,
    ) -> Result<Then, crate::Fault> {
        self.head(&mut input, idle)?;
        let State::Body { info, body, idle } = &mut self.state else {
            return Ok(Then::More);
        };
        let fields = usize::from(info.fields);
        let head = fields + 2;
        let mut used = if self.kept.is_empty() { head } else { 0 };
        let mut size = used;
        let bytes = input.get_mut();
        let cap = head + self.limit as usize;
        let more = if let sark_h1::Body::Length(left) = *body
            && self.kept.is_empty()
            && head + left.get() as usize <= WINDOW
        {
            size += left.get() as usize;
            if bytes.len() < size {
                return Ok(Then::More);
            }
            used = size;
            false
        } else {
            while body.has_body() {
                let (data, took) = body.read(bytes.get(used..).ok_or(sark::Refusal::Bad)?)?;
                if took == 0 {
                    break;
                }
                used += took;
                let len = data.len();
                if self.kept.len() + size + len > cap {
                    return Err(crate::Fault::Limit(self.limit));
                }
                if len != 0 && used - len != size {
                    bytes.copy_within(used - len..used, size);
                }
                size += len;
            }
            body.has_body() && !(ended && *body == sark_h1::Body::Open)
        };
        if more || !self.kept.is_empty() {
            let came = self.kept.len() + size;
            if self.kept.capacity() < came {
                self.kept
                    .reserve_exact((2 * came).min(cap) - self.kept.len());
            }
            self.kept.extend_from_slice(&bytes[..size]);
        }
        if more {
            input.take(used).ok_or(sark::Refusal::Bad)?;
            return Ok(Then::More);
        }
        let idle = idle.filter(|_wait| !ended && used == bytes.len());
        let kept = if info.gzip {
            use sark::press::Press;
            let text = if self.kept.is_empty() {
                &bytes[..size]
            } else {
                &self.kept[..]
            };
            let (lines, body) = text.split_at_checked(head).ok_or(sark::Refusal::Bad)?;
            let mut plain = Press::unpack(body, self.limit).map_err(crate::Fault::Gzip)?;
            let size = plain.len();
            plain.reserve_exact(fields);
            for line in lines[..fields].split_inclusive(|&byte| byte == b'\n') {
                if !is_packed(line) {
                    plain.extend_from_slice(line);
                }
            }
            info.fields = (plain.len() - size) as u16;
            input.take(used).ok_or(sark::Refusal::Bad)?;
            Some(plain)
        } else if !self.kept.is_empty() {
            use std::mem::take;
            input.take(used).ok_or(sark::Refusal::Bad)?;
            Some(take(&mut self.kept))
        } else {
            if order.part(&mut input, size).is_err() {
                return Err(crate::Fault::Limit(self.limit));
            }
            input.take(used - size).ok_or(sark::Refusal::Bad)?;
            None
        };
        let info = *info;
        Ok(Then::Whole { info, kept, idle })
    }
}
