use dope_manifold::network::connection::egress::pair;
use o3::{
    base::num::bounded,
    buffer::{bytes, pool, write::consume},
    mem::{self, Return, lease},
};

/// Bytes removed from protocol staging by one committed write.
#[must_use = "the returned write owns bytes removed from its session"]
pub enum Output<C> {
    Buffered(usize),
    Split { prefix_len: usize, body: C },
}

/// Rejected final-link preparation retaining the reusable prefix owner.
pub enum Reject {
    Empty(pool::Cursor),
    Failed { cause: Error, prefix: pool::Cursor },
}

/// Exact preparation failure after its reusable prefix has been returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Capacity(consume::Error),
    Overflow(bounded::Overflow<{ bytes::bounded::MAX as u32 }>),
    Body(dope_net::link::egress::load::Error),
}

const _: () = {
    assert!(size_of::<Reject>() == size_of::<pool::Cursor>() + size_of::<Error>());
    assert!(size_of::<Error>() == 3 * size_of::<usize>());
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    Prefix(dope_net::link::egress::load::Error),
    Body(pair::Error),
}

pub enum Offer<P: Return, B: Return> {
    Prefix(mem::Lease<P, lease::Open>),
    Body(mem::Lease<B, lease::Open>),
}
