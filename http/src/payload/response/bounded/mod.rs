use super::Encode;

pub trait Body: Encode {
    fn max_len(&self) -> usize;
}
