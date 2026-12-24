use std::num;

pub(super) mod act;
pub(super) mod h1;
pub(super) mod info;
pub(super) mod lane;
pub(super) mod own;
pub(super) mod pool;
pub(super) mod read;
pub(super) mod spell;

/// the HTTP that an origin is asked in, known when the program is compiled
pub trait Wire: Copy + 'static {
    /// its name in a hello of TLS, the only one that is offered
    const ALPN: &'static [u8];
    /// so many requests a connection takes at once
    const DEPTH: usize;
    /// so many connections to an origin, if its user says no number
    const EACH: num::NonZeroU32;
    /// one more is dialled only for what those that stand could not take
    const LEAN: bool;

    type Head: crate::Spell;
    /// the place of one request
    type Out<'a>;
    type Lane<'d, Q: crate::Request<Self>, H, I, T>;

    fn write<'a>(
        query: &'a crate::Query<Self>,
        out: Self::Out<'_>,
    ) -> Result<crate::Whole<'a>, crate::Wrong>;
}
