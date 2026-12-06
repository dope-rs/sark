pub mod chunks;
pub mod response;
mod sealed;

type Parsed<T, E> = Result<Option<T>, response::Error<E>>;
