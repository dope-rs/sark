use crate::{head, reply};

/// what a request takes for an answer, and whether its page may be packed at all
#[derive(Clone, Copy, Debug, Default)]
pub struct Offer {
    pub packs: bool,
    pub accept: head::Accept,
    pub is_silent: bool,
}

impl Offer {
    pub const LEAST: usize = 1 << 10;

    #[inline(always)]
    pub(in crate::reply) const fn is_plain(self, most: usize) -> bool {
        !self.packs || self.accept.is_any() || most < Self::LEAST && !self.accept.is_strict()
    }

    const fn is_varied(self, media: &reply::Media, size: usize) -> bool {
        self.packs && media.packs && size >= Self::LEAST
    }

    pub(in crate::reply) const fn is_packed(self, media: &reply::Media, size: usize) -> bool {
        self.is_varied(media, size) || self.packs && size != 0 && self.accept.is_strict()
    }

    pub(in crate::reply) fn pick(
        self,
        media: &reply::Media,
        size: usize,
        offers: &[head::Coding],
    ) -> head::Coding {
        if self.is_packed(media, size) {
            *self.accept.pick(offers).unwrap_or(&head::Coding::Plain)
        } else {
            head::Coding::Plain
        }
    }

    #[inline(always)]
    pub(in crate::reply) const fn lead(
        self,
        status: crate::Status,
        media: &'static reply::Media,
        size: usize,
    ) -> reply::Lead {
        use crate::reply::{Places, Size};
        reply::Lead {
            status,
            media,
            coding: if self.is_varied(media, size) {
                Some(head::Coding::Plain)
            } else {
                None
            },
            size: Size::Later(Places::NONE),
        }
    }
}
