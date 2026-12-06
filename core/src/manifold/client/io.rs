use dope_manifold::network::conn::egress::pair;
use dope_net::link::egress::load;
use o3::{
    base::num::bounded,
    buffer::{bytes::bounded::MAX, pool, write::consume},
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
    Overflow(bounded::Overflow<{ MAX as u32 }>),
    Body(load::Error),
}

const _: () = {
    assert!(size_of::<Reject>() == size_of::<pool::Cursor>() + size_of::<Error>());
    assert!(size_of::<Error>() == 3 * size_of::<usize>());
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    Prefix(load::Error),
    Body(pair::Error),
}
