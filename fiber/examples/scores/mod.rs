use cartel_redis::protocol::parser::frame::raw::{Groups, Scored};
use o3::buffer::write::Sink;
use sark_http::payload::response::exact::Overflow;
use sark_json::writing::{TryEncode, TrySize};

pub(super) struct Scores<'s, 'app, 'd>(pub(super) Groups<'s, 'app, 'd, 2, Scored<true>>);

#[sark_json::json(try_encode)]
struct Entry<'a> {
    user: &'a [u8],
    score: f64,
}

impl<'a> From<(&'a str, f64)> for Entry<'a> {
    fn from((user, score): (&'a str, f64)) -> Self {
        Self {
            user: user.into(),
            score,
        }
    }
}

impl TrySize for Scores<'_, '_, '_> {
    fn try_size(&self) -> Result<usize, Overflow> {
        let mut size = 2;
        for (i, row) in self.0.iter().enumerate() {
            size = Overflow::try_add(size, usize::from(i != 0))?;
            size = Overflow::try_add(size, Entry::from(row).try_size()?)?;
        }
        Ok(size)
    }
}

impl TryEncode for Scores<'_, '_, '_> {
    fn try_write<W: Sink>(&self, writer: &mut W) -> Result<(), W::Error> {
        writer.write_slice(b"[")?;
        for (i, row) in self.0.iter().enumerate() {
            if i != 0 {
                writer.write_slice(b",")?;
            }
            Entry::from(row).try_write(writer)?;
        }
        writer.write_slice(b"]")
    }
}
