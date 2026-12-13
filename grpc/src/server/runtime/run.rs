use crate::Key;
use crate::server::runtime::state;
use o3::depot::Bounds;

#[derive(Debug)]
pub enum Failure {
    Build(state::Error),
    Readiness { key: Key, cause: Bounds },
}
