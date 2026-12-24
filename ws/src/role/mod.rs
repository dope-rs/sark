use crate::{client, frame};
use dope_manifold::io;

mod sealed;

pub(crate) use sealed::Sealed;

pub trait Role: Sealed {
    /// whether the frames that come to it carry a mask
    const MASKED: bool;
    type Pen;

    fn write<B>(
        pen: &mut Self::Pen,
        kind: frame::Kind,
        space: &mut io::Space<'_, B>,
        body: &[u8],
    ) -> Result<(), io::Stall<B>>;
}

pub enum Server {}
pub enum Client {}

impl Role for Server {
    const MASKED: bool = true;
    type Pen = ();

    fn write<B>(
        (): &mut (),
        kind: frame::Kind,
        space: &mut io::Space<'_, B>,
        body: &[u8],
    ) -> Result<(), io::Stall<B>> {
        kind.write(space, body)
    }
}

impl Role for Client {
    const MASKED: bool = false;
    type Pen = client::Keys;

    fn write<B>(
        keys: &mut client::Keys,
        kind: frame::Kind,
        space: &mut io::Space<'_, B>,
        body: &[u8],
    ) -> Result<(), io::Stall<B>> {
        let key = keys.mask();
        let (head, place) = kind.cut(space, &key, body.len())?;
        head[1] |= 128;
        frame::Mask::new(key).copy(body, place);
        Ok(())
    }
}

impl Client {
    pub(crate) fn part(
        keys: &mut client::Keys,
        kind: frame::Kind,
        is_last: bool,
        out: &mut Vec<u8>,
        body: &[u8],
    ) {
        let key = keys.mask();
        let ([code, size], (word, long)) = kind.head(body.len());
        out.extend([if is_last { code } else { code & 127 }, size | 128]);
        out.extend(word.iter().flatten());
        out.extend(long.iter().flatten());
        out.extend(key);
        let from = out.len();
        out.resize(from + body.len(), 0);
        frame::Mask::new(key).copy(body, &mut out[from..]);
    }
}
