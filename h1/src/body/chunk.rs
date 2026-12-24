/// what one reading gives
#[derive(Debug, PartialEq, Eq)]
pub enum Chunk<'a> {
    More,
    Data(&'a [u8]),
    End,
}
