use crate::json::{self, derive};
use std::borrow;

/// what a member has beside its name and its value
pub(super) const SIGNS: usize = "\"\":".len();

/// an object whose names are data, in the order in which it is written
///
/// ```
/// let odds: sark::json::Pairs<&str, u32> = sark::json::Pairs(vec![("home", 3), ("away", 5)]);
/// assert_eq!(sark::json::Writer::text(&odds)?, r#"{"home":3,"away":5}"#);
/// # Ok::<(), sark::Error>(())
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Pairs<K, V>(pub Vec<(K, V)>);

impl<'a, W, M, K, V: crate::Decode<'a, M>> crate::Decode<'a, W> for Pairs<K, V>
where
    W: derive::Whole<Parts = (M, ())>,
    (M, ()): derive::Parts<Whole = W>,
    K: From<borrow::Cow<'a, str>>,
{
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        use std::collections::BTreeSet;
        let mut seen = BTreeSet::new();
        let mut pairs = Vec::new();
        let mut object = from.object()?;
        while let Some((name, value)) = object.named()? {
            use crate::request::Invalid;
            if !seen.insert(name.clone()) {
                return Err(value.fail(Invalid::Twice));
            }
            let pair = (K::from(name), value.read()?);
            if pairs.len() == pairs.capacity() {
                use crate::json::read::grown;
                let left = grown::<(K, V)>(value.place.left, pairs.len());
                value.place.left = left.ok_or(value.fail(Invalid::Room))?;
            }
            pairs.push(pair);
        }
        Ok(Self(pairs))
    }
}

impl<W, M, K: AsRef<str>, V: crate::Encode<M>> crate::Encode<W> for Pairs<K, V>
where
    W: derive::Whole<Parts = (M, ())>,
    (M, ()): derive::Parts<Whole = W>,
{
    const LEAST: usize = 2;

    fn encode(&self, out: &mut json::Writer<'_>) {
        object(self.0.iter().map(|(name, value)| (name, value)), out);
    }

    fn least(&self) -> usize {
        use crate::json::least::list;
        list(self.0.len(), SIGNS + V::LEAST)
    }
}

pub(super) fn object<'s, K, V, M>(
    pairs: impl Iterator<Item = (&'s K, &'s V)>,
    out: &mut json::Writer<'_>,
) where
    K: AsRef<str> + 's,
    V: crate::Encode<M> + 's,
{
    let mut lead = "{";
    for (name, value) in pairs {
        use crate::json::derive::{Close, Open};
        use o3::data::bytes::json::Quote;
        let head = ((lead, Quote(name.as_ref())), (":", Open::of(value)));
        let run = value.field(out, head);
        out.run((run, Close::of(value)));
        lead = ",";
    }
    out.run((if lead == "{" { lead } else { "" }, "}"));
}
