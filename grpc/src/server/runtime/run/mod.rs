mod drive;
mod egress;

use crate::{protocol::section, server::runtime::state};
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

pub(in crate::server) fn is_grpc(head: &section::Owner) -> bool {
    for field in head.iter() {
        if field.name == b"content-type"
            && (field.value == b"application/grpc" || field.value.starts_with(b"application/grpc+"))
        {
            return true;
        }
    }
    false
}
