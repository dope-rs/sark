use sark::{head, reply, request};
use std::time;

pub struct Call {
    pub(crate) limit: usize,
    pub(crate) gzip: bool,
}

impl<'a> head::Fields<'a> for Call {
    const NAMES: head::List = head::List::new(&[
        head::Name::new("grpc-timeout"),
        head::Name::new("grpc-encoding"),
    ]);
    const NUMBERS: bool = true;

    type Slots = (head::Slot<time::Duration>, head::Slot<bool>);
    type Held = head::Own<Self::Slots>;

    fn file((timeout, gzip): &mut Self::Slots, at: usize, value: request::Text<'a>) {
        match at {
            0 => timeout.put(duration(value.raw())),
            _ => gzip.put(match value.raw() {
                b"identity" => Ok(false),
                b"gzip" => Ok(true),
                _ => Err(request::Invalid::Type),
            }),
        }
    }
}

impl Call {
    pub const HEAD: usize = 5;
    /// so much memory a byte of a message takes at the most, but in lists of messages that are wider than 64 bytes
    pub(super) const WIDE: usize = 32;
    /// the place of a page has room for a message that is no longer
    pub(super) const SHORT: usize = (1 << 10) / Self::WIDE;

    pub fn admit(head: &head::Head<'_>) -> Result<(), sark::Refusal> {
        use sark::Verb;
        if head.verb != Verb::Post {
            use sark::Allow;
            return Err(sark::Refusal::Method(Allow::only(Verb::Post)));
        }
        let is_ours = head.body.media.is_some_and(|name| {
            use crate::MEDIA;
            name == MEDIA.name.as_bytes()
                || name.eq_ignore_ascii_case(MEDIA.name.as_bytes())
                || name.eq_ignore_ascii_case(b"application/grpc+proto")
        });
        if is_ours {
            Ok(())
        } else {
            Err(sark::Refusal::Media)
        }
    }

    #[inline(always)]
    pub fn open<'a>(
        wire: reply::Wire,
        body: request::Body<'_>,
        (timeout, gzip): <Self as head::Fields<'a>>::Slots,
        limit: usize,
    ) -> Result<(Self, Option<time::Duration>), crate::Refused> {
        if wire == reply::Wire::One {
            return Err(crate::Refused::Page(sark::Refusal::Version));
        }
        if timeout.is_free() && gzip.is_free() {
            return Ok((Self { limit, gzip: false }, None));
        }
        let asked = Self::asked((timeout, gzip), body, limit);
        asked.map_err(crate::Refused::Call)
    }

    #[inline(never)]
    fn asked<'a>(
        (timeout, gzip): <Self as head::Fields<'a>>::Slots,
        body: request::Body<'_>,
        limit: usize,
    ) -> Result<(Self, Option<time::Duration>), crate::Status> {
        let timeout = match timeout {
            head::Slot::Free => None,
            head::Slot::Good(timeout) => Some(timeout),
            head::Slot::Wrong(cause) => {
                return Err(crate::Status::invalid_argument(match cause {
                    request::Invalid::Twice => "duplicate grpc-timeout",
                    _ => "invalid grpc-timeout",
                }));
            }
        };
        let gzip = match gzip {
            head::Slot::Free => false,
            head::Slot::Good(gzip) => gzip,
            head::Slot::Wrong(request::Invalid::Twice) => {
                return Err(crate::Status::invalid_argument("duplicate grpc-encoding"));
            }
            head::Slot::Wrong(_) => {
                return Err(crate::Status::unimplemented("unsupported grpc-encoding"));
            }
        };
        let call = Self { limit, gzip };
        let Some(timeout) = timeout else {
            return Ok((call, None));
        };
        let left = timeout.saturating_sub(time::Duration::from_millis(body.age().get()));
        if left.is_zero() {
            return Err(crate::Status::late());
        }
        Ok((call, Some(left)))
    }

    #[inline(always)]
    pub(super) fn unary<T, R: crate::Reader<T>>(
        &self,
        request: &request::Request<'_>,
    ) -> Result<T, crate::Status> {
        if let Some(([0, a, b, c, d], message)) = request.body.split_first_chunk()
            && u32::from_be_bytes([*a, *b, *c, *d]) as usize == message.len()
        {
            Self::count(request, message)?;
            return Ok(R::read(message)?);
        }
        self.odd::<T, R>(request)
    }

    #[cold]
    fn odd<T, R: crate::Reader<T>>(
        &self,
        request: &request::Request<'_>,
    ) -> Result<T, crate::Status> {
        use crate::wire::frame::Frame;
        use std::cmp::Ordering;
        let parts = request.body.split_first_chunk();
        let (head, body) = parts.ok_or_else(crate::Status::short)?;
        let frame = Frame::read(head, self)?;
        match body.len().cmp(&frame.size) {
            Ordering::Less => Err(crate::Status::short()),
            Ordering::Greater => Err(crate::Status::extra()),
            Ordering::Equal => {
                let text = frame.text(body)?;
                Self::count(request, &text)?;
                Ok(R::read(&text)?)
            }
        }
    }

    /// what a message takes of the memory that its page may keep while it waits
    #[inline(always)]
    fn count(request: &request::Request<'_>, text: &[u8]) -> Result<(), crate::Status> {
        if text.len() > Self::SHORT {
            let left = request.room.get().checked_sub(Self::WIDE * text.len());
            request.room.set(left.ok_or(sark::Refusal::Busy)?);
        }
        Ok(())
    }
}

fn duration(text: &[u8]) -> Result<time::Duration, request::Invalid> {
    use o3::proof::decimal::{Entire, Liberal, Parsing, Signless};
    let (unit, digits) = text.split_last().ok_or(request::Invalid::Type)?;
    if digits.len() > 8 {
        return Err(request::Invalid::Type);
    }
    let n = Parsing::<u64, Signless, Liberal, Entire>::parse(digits);
    let n = n.map_err(|_digits| request::Invalid::Type)?;
    Ok(match unit {
        b'H' => time::Duration::from_secs(n * 3600),
        b'M' => time::Duration::from_secs(n * 60),
        b'S' => time::Duration::from_secs(n),
        b'm' => time::Duration::from_millis(n),
        b'u' => time::Duration::from_micros(n),
        b'n' => time::Duration::from_nanos(n),
        _ => return Err(request::Invalid::Type),
    })
}
