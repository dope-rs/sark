use o3::buffer::pool::packed;

pub struct Prefix;

impl Prefix {
    pub const LEN: usize = packed::LEN;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Prefix { required: usize, available: usize },
    Payload { required: usize, available: usize },
    Indexing { value: u8 },
}
