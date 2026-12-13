pub mod chunks;
pub mod response;

type Parsed<T, E> = Result<Option<T>, response::Error<E>>;
