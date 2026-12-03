use crate::body;
use o3::mem::Rejected;

pub mod raw;

#[derive(Debug)]
pub enum PushError<O, E> {
    Body(body::Error),
    Codec(Rejected<O, E>),
}

impl<O, E> PushError<O, E> {
    pub fn discard(self) -> PushError<(), E> {
        match self {
            Self::Body(error) => PushError::Body(error),
            Self::Codec(rejected) => {
                let (source, error) = rejected.into_parts();
                drop(source);
                PushError::Codec(Rejected::new((), error))
            }
        }
    }
}
