use crate::head;

pub(super) mod part;

const PATH: u128 = Target::PATH;
const QUERY: u128 = PATH | 1 << b'?';

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Target<'a> {
    pub path: &'a [u8],
    pub query: &'a [u8],
}

impl<'a> Target<'a> {
    pub(crate) const NAME: u128 = head::letters(b"-._~!$&'()*+,;=");

    pub(crate) const PATH: u128 = Self::NAME | 1 << b':' | 1 << b'@' | 1 << b'/';

    /// the target in front of `end`, or of the end of the text if that is nothing
    pub fn lead<const N: usize>(text: &'a [u8], end: &[u8; N]) -> Option<(Self, &'a [u8])> {
        use crate::head::scan::run;
        if !matches!(text, [b'/', ..]) {
            return None;
        }
        let (path, rest) = run::<PATH>(text);
        let (target, rest) = if let [b'?', rest @ ..] = rest {
            let (query, rest) = run::<QUERY>(rest);
            (Self { path, query }, rest)
        } else {
            let query = &path[..0];
            (Self { path, query }, rest)
        };
        if let Some(rest) = behind(rest, end) {
            return Some((target, rest));
        }
        let (target, rest) = target.more(text, rest);
        Some((target, behind(rest, end)?))
    }

    /// goes on where another letter stopped it
    fn more(self, text: &'a [u8], mut rest: &'a [u8]) -> (Self, &'a [u8]) {
        let Self { mut path, .. } = self;
        if text.len() - rest.len() == path.len() {
            rest = Self::tail::<PATH>(rest);
            path = text.split_at(text.len() - rest.len()).0;
            let [b'?', tail @ ..] = rest else {
                let query = &path[..0];
                return (Self { path, query }, rest);
            };
            rest = tail;
        }
        let query = text.split_at(path.len() + 1).1;
        let tail = Self::tail::<QUERY>(rest);
        let (query, rest) = query.split_at(query.len() - tail.len());
        (Self { path, query }, rest)
    }

    /// a path that ends at `end`, and the query behind it
    pub(crate) fn split(text: &'a [u8], end: u64) -> Self {
        let parts = text.split_at_checked((end as usize).max(1));
        let (path, query) = parts.unwrap_or((text, b""));
        Self {
            path,
            query: query.get(1..).unwrap_or(query),
        }
    }

    pub fn parse(text: &'a [u8]) -> Option<Self> {
        let (target, _) = Self::lead(text, b"")?;
        Some(target)
    }

    pub fn is_query(text: &[u8]) -> bool {
        Self::tail::<QUERY>(text).is_empty()
    }

    /// what stands behind letters of this set and those that are spelled by their number
    pub(crate) fn tail<const SET: u128>(mut text: &[u8]) -> &[u8] {
        loop {
            use o3::data::bytes::scan::Class;
            while let [b'%', a, b, tail @ ..] = text {
                use o3::data::bytes::scan::Hex;
                if Hex::pair([*a, *b]).is_err() {
                    return text;
                }
                text = tail;
            }
            text = Class::<SET, true>::cut(text).1;
            if !matches!(text, [b'%', _, _, ..]) {
                return text;
            }
        }
    }
}

fn behind<'a, const N: usize>(rest: &'a [u8], end: &[u8; N]) -> Option<&'a [u8]> {
    if N == 0 {
        return rest.is_empty().then_some(rest);
    }
    rest.strip_prefix(end)
}
