use crate::server::runtime::state;
use o3::depot::index::bitmap;
use sark_h2::stream::Key;

#[derive(Debug)]
pub enum Failure {
    Build(state::Error),
    Readiness {
        key: Key,
        cause: bitmap::Error,
    },
    Capacity {
        stream: Key,
        active: usize,
        limit: usize,
    },
    Occupied {
        stream: Key,
    },
}
