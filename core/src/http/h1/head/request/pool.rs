use crate::http::h1::{
    head::request::{Route, offers, sealed},
    switch,
};
use borrowed::Tag;
use o3::buffer::{
    pool::{CreateError, borrowed},
    write::{Commit, consume},
};

pub const MAX: u16 = (1 << 13) - 1;

pub(super) fn tag(intent: switch::Intent) -> Tag {
    match intent {
        switch::Intent::None => Tag::First,
        switch::Intent::Connect => Tag::Second,
        switch::Intent::Upgrade => Tag::Third,
    }
}

pub struct Pool(borrowed::Sections<MAX>);

impl Pool {
    pub fn try_new(slots: usize, capacity: usize) -> Result<Self, CreateError> {
        borrowed::Sections::try_new(slots, capacity).map(Self)
    }

    pub fn open(&self) -> Option<Open<'_>> {
        self.0.open().map(Open)
    }

    pub fn slots(&self) -> usize {
        self.0.pool().slots()
    }

    pub fn available(&self) -> usize {
        self.0.pool().available()
    }
}

const _: () = assert!(size_of::<Pool>() == size_of::<usize>());

pub struct Open<'d>(borrowed::Open<'d, MAX>);

impl<'d> Open<'d> {
    pub fn buffer(self, source: &[u8]) -> Result<borrowed::Buf<'d, MAX>, consume::Error> {
        self.0.buffer(source)
    }

    pub fn seal(self, route: Route<&[u8]>) -> Result<Meta<'d>, consume::Error> {
        let mut out = self
            .0
            .try_pair(route.method(), route.target(), tag(route.transition()))?;
        if let Some(offers) = offers::View::from_route(route) {
            let mut spare = out.spare();
            offers.write_into(&mut spare)?;
            Commit::commit(spare);
        }
        Ok(Meta(out.freeze()))
    }
}

const _: () = assert!(size_of::<Open<'_>>() == 2 * size_of::<usize>());

/// Request-head authority retained for exactly one upstream response lifetime.
pub struct Meta<'d>(pub(super) borrowed::Section<'d>);

impl Meta<'_> {
    pub fn method(&self) -> &str {
        sealed::parts(self).0
    }

    pub fn target(&self) -> &str {
        sealed::parts(self).1
    }

    pub fn transition(&self) -> switch::Intent {
        match self.0.parts().1 {
            Tag::First => switch::Intent::None,
            Tag::Second => switch::Intent::Connect,
            Tag::Third => switch::Intent::Upgrade,
        }
    }

    pub fn select(
        &self,
        selected: &[u8],
    ) -> Result<Option<switch::Selection>, switch::UpgradeError> {
        sealed::offers(self)
            .map(|offers| switch::Selection::from_offers(offers, selected))
            .transpose()
    }
}

const _: () = assert!(size_of::<Meta<'static>>() == 2 * size_of::<usize>());
