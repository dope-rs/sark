use crate::{
    json::{self, derive},
    request,
};
use std::{borrow, collections};

/// what a member has beside its name and its value
const SIGNS: usize = "\"\":".len();
/// so many places the first member of a `BTreeMap` takes at once
const NODE: usize = 11;

/// an object whose names are data, in the order in which it is written
///
/// ```
/// let odds: sark::json::Pairs<&str, u32> = sark::json::Pairs(vec![("home", 3), ("away", 5)]);
/// assert_eq!(sark::json::Writer::text(&odds)?, r#"{"home":3,"away":5}"#);
/// # Ok::<(), sark::Error>(())
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Pairs<K, V>(pub Vec<(K, V)>);

macro_rules! nested {
    ($of:ty => $whole:ty $(, $k:ident)?) => {
        impl<'a, K, V $(, $k)?> crate::Decode<'a, $whole> for Pairs<K, V>
        where
            K: From<borrow::Cow<'a, str>>,
            V: crate::Decode<'a, $of>,
        {
            fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
                let mut seen = collections::BTreeSet::new();
                let mut pairs = Vec::new();
                let mut object = from.object()?;
                while let Some((name, value)) = object.named()? {
                    if !seen.insert(name.clone()) {
                        return Err(value.fail(request::Invalid::Twice));
                    }
                    let pair = (K::from(name), value.read()?);
                    if pairs.len() == pairs.capacity() {
                        use crate::json::read::grown;
                        let left = grown::<(K, V)>(value.place.left, pairs.len());
                        value.place.left = left.ok_or(value.fail(request::Invalid::Room))?;
                    }
                    pairs.push(pair);
                }
                Ok(Self(pairs))
            }
        }

        impl<'a, K, V $(, $k)?> crate::Decode<'a, $whole> for collections::BTreeMap<K, V>
        where
            K: From<borrow::Cow<'a, str>> + Ord,
            V: crate::Decode<'a, $of>,
        {
            fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
                let mut pairs = Self::new();
                let mut object = from.object()?;
                let mut first = NODE * size_of::<(K, V)>() + 64;
                while let Some((name, value)) = object.named()? {
                    use collections::btree_map::Entry;
                    let Entry::Vacant(place) = pairs.entry(K::from(name)) else {
                        return Err(value.fail(request::Invalid::Twice));
                    };
                    use crate::json::read::weight;
                    use std::mem::take;
                    let more = weight::<(K, V)>() + 2 * size_of::<(K, V)>();
                    value.place.pay(take(&mut first) + more)?;
                    place.insert(value.read()?);
                }
                Ok(pairs)
            }
        }

        impl<K: AsRef<str>, V: crate::Encode<$of> $(, $k)?> crate::Encode<$whole>
            for Pairs<K, V>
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

        impl<K: AsRef<str>, V: crate::Encode<$of> $(, $k)?> crate::Encode<$whole>
            for collections::BTreeMap<K, V>
        {
            const LEAST: usize = 2;

            fn encode(&self, out: &mut json::Writer<'_>) {
                object(self.iter(), out);
            }

            fn least(&self) -> usize {
                use crate::json::least::list;
                list(self.len(), SIGNS + V::LEAST)
            }
        }
    };
}

nested!(() => ());
nested!(derive::Mark<M> => derive::Mark<derive::Mark<M>>, M);

fn object<'s, K, V, M>(pairs: impl Iterator<Item = (&'s K, &'s V)>, out: &mut json::Writer<'_>)
where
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
