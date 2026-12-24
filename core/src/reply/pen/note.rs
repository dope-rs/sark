#[derive(Clone, Copy, Debug)]
pub struct Note {
    pub status: crate::Status,
    pub size: Option<u64>,
}
